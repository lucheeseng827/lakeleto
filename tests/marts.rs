//! Marts: versions written by `create-table --version`, promoted by their checks, read by
//! `@latest` — through the library, the CLI and the server.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lakeleto::error::EngineError;
use lakeleto::mart::{self, Mart, Refresh, State};
use lakeleto::table_out::{Origin, WriteDir};
use lakeleto::{EngineRegistry, LocalReaderEngine, RequestContext, RowStream, Source};

/// `rows` cities and their revenue; `extra` adds a column.
fn batch(rows: usize, extra: bool) -> RecordBatch {
    let mut fields = vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("revenue", DataType::Int64, false),
    ];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            (0..rows).map(|i| format!("city{i}")).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            (0..rows as i64).map(|i| i * 10).collect::<Vec<_>>(),
        )),
    ];
    if extra {
        fields.push(Field::new("orders", DataType::Int64, false));
        columns.push(Arc::new(Int64Array::from(vec![1; rows])));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn stream(b: &RecordBatch) -> RowStream {
    RowStream::from_batch(lakeleto::RowBatch {
        schema: b.schema(),
        batches: vec![b.clone()],
    })
}

fn engines() -> EngineRegistry {
    EngineRegistry::new(Arc::new(LocalReaderEngine::default()))
}

/// Refresh the mart `name` under `wd` with `b`, checked as `create-table --version` checks.
fn refresh(wd: &WriteDir, name: &str, b: &RecordBatch) -> Refresh {
    let engines = engines();
    let ctx = RequestContext::detached();
    mart::refresh(
        wd,
        name,
        || Ok(stream(b)),
        Origin::Query {
            sql: None,
            tables: Vec::new(),
        },
        |m, v, baseline| mart::gates(&ctx, &engines, m, v, baseline, 10),
    )
    .unwrap()
}

fn write_dir() -> (tempfile::TempDir, WriteDir) {
    let dir = tempfile::tempdir().unwrap();
    let wd = WriteDir::open(dir.path()).unwrap();
    (dir, wd)
}

fn latest(wd: &WriteDir, name: &str) -> PathBuf {
    wd.path().join(format!("{name}{}", mart::LATEST))
}

// ---- the library ----------------------------------------------------------------------------

#[test]
fn refreshes_that_pass_move_latest_and_one_that_fails_leaves_it() {
    let (_d, wd) = write_dir();
    let first = refresh(&wd, "marts/revenue", &batch(4, false));
    assert_eq!(first.state, State::Promoted);
    assert_eq!((first.record, first.baseline.as_deref()), (Some(1), None));
    assert_eq!(first.exit_code(), 0);

    // A column added is allowed; the second is checked against the first.
    let second = refresh(&wd, "marts/revenue", &batch(4, true));
    assert_eq!(second.state, State::Promoted, "{:?}", second.gates);
    assert_eq!(second.baseline.as_deref(), Some(first.version.as_str()));
    assert!(second.version > first.version, "names only increase");
    assert_eq!(second.latest.as_deref(), Some(second.version.as_str()));

    // Three of four rows gone: past the 10% allowed. The version stays, unpromoted.
    let third = refresh(&wd, "marts/revenue", &batch(1, true));
    assert_eq!(third.state, State::Unpromoted);
    assert_eq!(third.exit_code(), 3);
    assert_eq!(third.latest.as_deref(), Some(second.version.as_str()));
    assert!(Path::new(&third.table.path).is_file());
    let fail: Vec<_> = third
        .gates
        .iter()
        .filter(|g| g.status == lakeleto::check::Status::Fail)
        .map(|g| g.name.name())
        .collect();
    assert_eq!(fail, ["row-count"]);

    // A column removed fails the schema gate, against the version `@latest` still is.
    let fourth = refresh(&wd, "marts/revenue", &batch(4, false));
    assert_eq!(fourth.state, State::Unpromoted);
    assert_eq!(fourth.baseline.as_deref(), Some(second.version.as_str()));

    // The provenance in a version's footer names the version.
    let prov = lakeleto::table_out::read_provenance(Path::new(&second.table.path))
        .unwrap()
        .unwrap();
    assert_eq!(prov.name, format!("marts/revenue/{}", second.version));

    let source = Source::resolve(latest(&wd, "marts/revenue"), None).unwrap();
    assert_eq!(source.path, Path::new(&second.table.path));

    // Each promotion's record keeps the checks it passed; the refused versions have none.
    let records = Mart::at(&wd.path().join("marts/revenue"))
        .unwrap()
        .promotions()
        .unwrap();
    let checks = |r: &mart::Promotion| {
        r.checks
            .iter()
            .map(|c| (c.gate.clone(), c.status.clone()))
            .collect::<Vec<_>>()
    };
    let pair = |g: &str, s: &str| (g.to_string(), s.to_string());
    assert_eq!(records.len(), 2);
    assert_eq!(
        checks(&records[0]),
        [pair("schema", "skipped"), pair("row-count", "skipped")]
    );
    assert_eq!(
        checks(&records[1]),
        [pair("schema", "pass"), pair("row-count", "pass")]
    );
    assert!(
        records[1].checks[1].reason.contains("4 → 4 rows"),
        "{:?}",
        records[1]
    );
    assert!(records
        .iter()
        .flat_map(|r| &r.checks)
        .all(|c| c.contract.is_none()));
}

/// A name another writer took between choosing it and publishing is never replaced: the rows are
/// written again under a later name.
#[test]
fn a_name_another_writer_took_is_written_again_under_the_next() {
    let (_d, wd) = write_dir();
    let first = refresh(&wd, "revenue", &batch(4, false));
    let dir = wd.path().join("revenue");
    let b = batch(4, false);
    let mut calls = 0;
    let mut planted = Vec::new();
    let engines = engines();
    let ctx = RequestContext::detached();
    let out = mart::refresh(
        &wd,
        "revenue",
        || {
            calls += 1;
            if calls == 1 {
                // The name chosen just now is the later of this second, give or take one, and the
                // second after the newest version: take every name it could be.
                let m = Mart::at(&dir).unwrap();
                let newest = mart::parse_version(m.versions().unwrap().last().unwrap()).unwrap();
                let now = lakeleto::check::now_ms() / 1000;
                for secs in (newest + 1).max(now - 1)..=now + 1 {
                    let v = mart::version_name(secs);
                    std::fs::write(m.version_path(&v), b"PAR1").unwrap();
                    planted.push(v);
                }
            }
            Ok(stream(&b))
        },
        Origin::Query {
            sql: None,
            tables: Vec::new(),
        },
        |m, v, baseline| mart::gates(&ctx, &engines, m, v, baseline, 10),
    )
    .unwrap();
    assert_eq!(calls, 2, "written twice");
    assert!(
        planted.iter().all(|p| out.version > *p),
        "{planted:?} {out:?}"
    );
    assert_eq!(out.state, State::Promoted);
    assert_eq!(out.baseline.as_deref(), Some(first.version.as_str()));
}

#[test]
fn nothing_but_a_version_is_written_inside_a_mart() {
    let (_d, wd) = write_dir();
    refresh(&wd, "marts/revenue", &batch(2, false));
    // A table named like a version would sort every later version after it.
    let err = wd
        .write(
            "marts/revenue/v20991231T235959Z",
            stream(&batch(1, false)),
            Origin::Query {
                sql: None,
                tables: Vec::new(),
            },
        )
        .unwrap_err();
    assert!(matches!(err, EngineError::Conflict(_)), "{err}");
    assert!(err.to_string().contains("inside the mart"), "{err}");

    // A mart's name has room for its versions, and is not inside another mart.
    let err = mart::open_in(&wd, "a/b/c").unwrap_err().to_string();
    assert!(err.contains("1 to 2"), "{err}");
    refresh(&wd, "outer", &batch(2, false));
    let err = mart::open_in(&wd, "outer/inner").unwrap_err().to_string();
    assert!(err.contains("inside the mart"), "{err}");
    // A table beside a mart, of the mart's own name, is another file.
    wd.write(
        "marts/revenue",
        stream(&batch(1, false)),
        Origin::Query {
            sql: None,
            tables: Vec::new(),
        },
    )
    .unwrap();
}

/// A directory read follows symlinked directories, so a mart reached through one is found by the
/// walk that read makes, detected or with a format named.
#[cfg(unix)]
#[test]
fn a_mart_through_a_symlinked_directory_is_not_read_as_part_of_one_table() {
    let (_d, wd) = write_dir();
    refresh(&wd, "revenue", &batch(2, false));
    let lake = tempfile::tempdir().unwrap();
    std::fs::create_dir(lake.path().join("part=1")).unwrap();
    std::fs::copy(
        wd.path().join("revenue").join(format!(
            "{}.parquet",
            Mart::at(&wd.path().join("revenue"))
                .unwrap()
                .versions()
                .unwrap()[0]
        )),
        lake.path().join("part=1/data.parquet"),
    )
    .unwrap();
    // A plain partitioned directory reads.
    Source::resolve(lake.path(), None).unwrap();
    std::os::unix::fs::symlink(wd.path().join("revenue"), lake.path().join("part=2")).unwrap();
    for format in [None, Some("parquet")] {
        let err = Source::resolve(lake.path(), format)
            .unwrap_err()
            .to_string();
        assert!(err.contains("holds the mart"), "{format:?}: {err}");
    }
}

#[test]
fn an_unpromoted_version_is_read_only_by_who_asks_and_a_remote_name_is_not_resolved_here() {
    let (_d, wd) = write_dir();
    refresh(&wd, "revenue", &batch(4, false));
    let bad = refresh(&wd, "revenue", &batch(1, false));
    let path = Path::new(&bad.table.path);
    for format in [None, Some("parquet")] {
        let err = Source::resolve(path, format).unwrap_err();
        assert!(
            matches!(err, EngineError::Forbidden(_)),
            "{format:?}: {err}"
        );
    }
    let ctx = RequestContext::detached().with_unpromoted();
    Source::resolve_in(path, None, &ctx, lakeleto::RemoteProbe::Ambient).unwrap();

    // `--remote-url` sends the name as it is: the server resolves its own marts.
    let remote = Source::unresolved("marts/revenue@latest", Some("parquet")).unwrap();
    assert_eq!(remote.path, Path::new("marts/revenue@latest"));
    let remote = Source::unresolved("marts/revenue@latest", None).unwrap();
    assert_eq!(remote.path, Path::new("marts/revenue@latest"));
}

// ---- the CLI --------------------------------------------------------------------------------

#[cfg(feature = "parquet-out")]
mod cli {
    use std::path::Path;
    use std::process::{Command, Output};

    fn lakeleto(dir: &Path, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_lakeleto"))
            .args(args)
            .current_dir(dir)
            .output()
            .expect("lakeleto runs")
    }

    fn json(out: &Output) -> serde_json::Value {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "{e}: {}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    }

    fn csv(dir: &Path, name: &str, rows: usize) {
        let mut text = "city,revenue\n".to_string();
        for i in 0..rows {
            text.push_str(&format!("c{i},{}\n", i * 10));
        }
        std::fs::write(dir.join(name), text).unwrap();
    }

    /// `create-table <mart> --version` copying `file`, as JSON, and its exit code.
    fn refresh(dir: &Path, file: &str) -> (i32, serde_json::Value) {
        let out = lakeleto(
            dir,
            &[
                "create-table",
                "marts/revenue",
                "--version",
                "--write-dir",
                "wd",
                "--file",
                file,
                "-o",
                "json",
            ],
        );
        (out.status.code().unwrap(), json(&out))
    }

    #[test]
    fn two_refreshes_move_latest_a_failing_one_exits_3_and_a_withdrawal_falls_back() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir(d.join("wd")).unwrap();
        csv(d, "four.csv", 4);
        csv(d, "one.csv", 1);

        let (code, first) = refresh(d, "four.csv");
        assert_eq!((code, first["state"].as_str()), (0, Some("promoted")));
        let (code, second) = refresh(d, "four.csv");
        assert_eq!((code, second["record"].as_u64()), (0, Some(2)));
        assert_eq!(second["baseline"], first["version"]);
        let (code, failed) = refresh(d, "one.csv");
        assert_eq!((code, failed["state"].as_str()), (3, Some("unpromoted")));
        assert_eq!(failed["latest"], second["version"]);

        let read = |path: &str, extra: &[&str]| {
            let mut args = vec!["head", path, "-o", "json"];
            args.extend_from_slice(extra);
            lakeleto(d, &args)
        };
        let rows = json(&read("wd/marts/revenue@latest", &[]));
        assert_eq!(rows.as_array().map(Vec::len), Some(4), "{rows}");

        // The unpromoted version, refused unless asked for, and labelled when it is.
        let unpromoted = format!(
            "wd/marts/revenue/{}.parquet",
            failed["version"].as_str().unwrap()
        );
        let out = read(&unpromoted, &[]);
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("is not promoted"));
        let out = read(&unpromoted, &["--unpromoted"]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stderr).contains("NOT promoted"));
        assert_eq!(json(&out).as_array().map(Vec::len), Some(1));

        // Withdrawn: `@latest` falls back; the version still reads by its name.
        let withdraw = |v: &serde_json::Value| {
            lakeleto(
                d,
                &[
                    "create-table",
                    "marts/revenue",
                    "--write-dir",
                    "wd",
                    "--withdraw",
                    v.as_str().unwrap(),
                    "-o",
                    "json",
                ],
            )
        };
        let out = json(&withdraw(&second["version"]));
        assert_eq!(out["withdrawn"], true);
        assert_eq!(out["latest"], first["version"]);
        assert_eq!(json(&withdraw(&second["version"]))["withdrawn"], false);
        let out = withdraw(&failed["version"]);
        assert_eq!(
            out.status.code(),
            Some(1),
            "an unpromoted version has nothing to withdraw"
        );
        let pinned = format!(
            "wd/marts/revenue/{}.parquet",
            second["version"].as_str().unwrap()
        );
        assert!(read(&pinned, &[]).status.success());

        // A diff of two marts' latest versions reads them whole, not as snapshots.
        let out = lakeleto(d, &["diff", "wd/marts/revenue@latest", &pinned]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );

        // The mart's directory, and the one holding it, are not one table.
        for dir_read in ["wd/marts/revenue", "wd/marts"] {
            let out = read(dir_read, &[]);
            assert_eq!(out.status.code(), Some(1), "{dir_read}");
        }
    }

    #[test]
    fn unpromoted_is_refused_where_nothing_could_serve_it() {
        let dir = tempfile::tempdir().unwrap();
        let out = lakeleto(
            dir.path(),
            &[
                "head",
                "x",
                "--unpromoted",
                "--remote-url",
                "http://127.0.0.1:9",
            ],
        );
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("--remote-url"));
        #[cfg(feature = "serve")]
        {
            // Refused before it binds: the address is one no server could take.
            let out = lakeleto(
                dir.path(),
                &["serve", "--unpromoted", "--addr", "not-an-address"],
            );
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(err.contains("serve --unpromoted"), "{err}");
        }
        // A withdrawal names a version, checked before it is any part of a path.
        std::fs::create_dir(dir.path().join("wd")).unwrap();
        let out = lakeleto(
            dir.path(),
            &[
                "create-table",
                "m",
                "--write-dir",
                "wd",
                "--withdraw",
                "../../etc",
            ],
        );
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("not a version's name"));
        let out = lakeleto(
            dir.path(),
            &[
                "create-table",
                "m",
                "--write-dir",
                "wd",
                "--withdraw",
                "v20261130T040000Z",
            ],
        );
        assert!(String::from_utf8_lossy(&out.stderr).contains("no mart `m`"));
        // And `--max-row-drop` means nothing without `--version`.
        let out = lakeleto(
            dir.path(),
            &[
                "create-table",
                "t",
                "--write-dir",
                ".",
                "--file",
                "x.csv",
                "--max-row-drop",
                "5",
            ],
        );
        assert_eq!(out.status.code(), Some(2));
    }
}

// ---- a contract in promotion ------------------------------------------------------------------

#[cfg(feature = "parquet-out")]
mod contract {
    use std::path::Path;
    use std::process::{Command, Output};

    fn lakeleto(dir: &Path, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_lakeleto"))
            .args(args)
            .current_dir(dir)
            .output()
            .expect("lakeleto runs")
    }

    /// Orders: a unique id, an amount of at least 0, and a currency of two.
    const CONTRACT: &str =
        "covenant: 1\nid: orders\nversion: 1.0.0\nmodels:\n  orders:\n    fields:\n      \
        id:\n        type: integer\n        required: true\n        unique: true\n      \
        amount:\n        type: float\n        required: true\n        min: 0\n      \
        currency:\n        type: string\n        required: true\n        allowed: [USD, EUR]\n";

    /// Promotion record `number` of the mart, as written.
    #[cfg(feature = "contracts")]
    fn record(dir: &Path, number: u64) -> serde_json::Value {
        let path = dir.join(format!("wd/marts/orders/promoted/{number:06}.json"));
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap()
    }

    /// The check named `gate` in a promotion record.
    #[cfg(feature = "contracts")]
    fn check(record: &serde_json::Value, gate: &str) -> Option<serde_json::Value> {
        record["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["gate"] == gate)
            .cloned()
    }

    /// The versions written so far: nothing a refused refresh may add to.
    fn versions(dir: &Path) -> usize {
        std::fs::read_dir(dir.join("wd/marts/orders"))
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy().ends_with(".parquet"))
                    .count()
            })
            .unwrap_or(0)
    }

    fn refresh(dir: &Path, file: &str, extra: &[&str]) -> Output {
        let mut args = vec![
            "create-table",
            "marts/orders",
            "--version",
            "--write-dir",
            "wd",
            "--file",
            file,
            "-o",
            "json",
        ];
        args.extend_from_slice(extra);
        lakeleto(dir, &args)
    }

    fn setup() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir(d.join("wd")).unwrap();
        std::fs::write(d.join("orders.yaml"), CONTRACT).unwrap();
        std::fs::write(
            d.join("good.csv"),
            "id,amount,currency\n1,9.5,USD\n2,0,EUR\n3,12,USD\n4,3,EUR\n",
        )
        .unwrap();
        // As many rows, so the row count passes: only the contract can refuse it.
        std::fs::write(
            d.join("bad.csv"),
            "id,amount,currency\n1,9.5,USD\n2,-5,GBP\n3,12,USD\n4,3,EUR\n",
        )
        .unwrap();
        dir
    }

    #[cfg(feature = "contracts")]
    #[test]
    fn a_version_is_promoted_only_within_its_contract() {
        let dir = setup();
        let d = dir.path();
        let json = |out: &Output| -> serde_json::Value {
            serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
                panic!(
                    "{e}: {}{}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                )
            })
        };
        let gate = |report: &serde_json::Value, name: &str| {
            report["gates"]
                .as_array()
                .unwrap()
                .iter()
                .find(|g| g["name"] == name)
                .unwrap_or_else(|| panic!("no {name} gate: {report}"))
                .clone()
        };

        let first = refresh(d, "good.csv", &["--contract", "orders.yaml"]);
        assert_eq!(
            first.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&first.stderr)
        );
        let first = json(&first);
        assert_eq!(first["state"], "promoted");
        assert_eq!(gate(&first, "contract")["status"], "pass");
        let named = serde_json::json!({ "id": "orders", "version": "1.0.0", "model": "orders" });
        assert_eq!(first["contract"], named);
        // Its record names the contract it was held to, with the other checks it passed.
        let kept = record(d, 1);
        let contract = check(&kept, "contract").expect("a contract check");
        assert_eq!(
            (&contract["status"], &contract["contract"]),
            (&serde_json::json!("pass"), &named),
            "{kept}"
        );
        assert!(check(&kept, "schema").is_some() && check(&kept, "row-count").is_some());

        // Breaking the contract is the only thing wrong with it: refused, kept, `@latest` stays.
        // The contract read it while it was unpromoted, without `--unpromoted`.
        let out = refresh(d, "bad.csv", &["--contract", "orders.yaml"]);
        assert_eq!(
            out.status.code(),
            Some(3),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let refused = json(&out);
        assert_eq!(refused["state"], "unpromoted");
        assert_eq!(refused["latest"], first["version"]);
        assert_eq!(gate(&refused, "row-count")["status"], "pass");
        let contract = gate(&refused, "contract");
        assert_eq!(contract["status"], "fail", "{contract}");
        assert!(
            contract["reason"]
                .as_str()
                .unwrap()
                .contains("2 violations"),
            "{contract}"
        );
        // What the rows held stays out of the report.
        assert!(!String::from_utf8_lossy(&out.stdout).contains("GBP"));

        // Without `--contract` the same rows are promoted: a contract checks only when given.
        let out = refresh(d, "bad.csv", &[]);
        assert_eq!(out.status.code(), Some(0));
        assert!(json(&out)["gates"]
            .as_array()
            .unwrap()
            .iter()
            .all(|g| g["name"] != "contract"));
        // And its record says so: no contract check, where the first has one.
        let kept = record(d, 2);
        assert!(check(&kept, "contract").is_none(), "{kept}");
        assert!(check(&kept, "row-count").is_some(), "{kept}");
    }

    /// Nothing is removed, so a refresh that could never be checked writes nothing: a contract
    /// that does not read, one with rules this checker cannot enforce, and no SQL engine to read
    /// the rows are all refused first.
    #[cfg(feature = "contracts")]
    #[test]
    fn a_refresh_that_could_not_be_checked_writes_no_version() {
        let dir = setup();
        let d = dir.path();
        std::fs::write(d.join("broken.yaml"), "covenant: 1\nid: [\n").unwrap();
        std::fs::write(
            d.join("partial.yaml"),
            "apiVersion: v3.2.0\nkind: DataContract\nid: orders\nversion: 1.0.0\nschema:\n  - name: \
             orders\n    properties:\n      - name: id\n        logicalType: integer\n        \
             required: true\n\n    quality:\n      - type: sql\n        query: SELECT 1\n        \
             mustBe: 0\n",
        )
        .unwrap();
        for (extra, says) in [
            (&["--contract", "broken.yaml"][..], ""),
            (&["--contract", "partial.yaml"][..], "--allow-unenforced"),
            (&["--contract", "orders.yaml", "--model", "nope"][..], ""),
            (
                &["--contract", "orders.yaml", "--engine", "local"][..],
                "--engine local",
            ),
        ] {
            let out = refresh(d, "good.csv", extra);
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{extra:?}: {err}");
            assert!(err.contains(says), "{extra:?}: {err}");
            assert_eq!(versions(d), 0, "{extra:?} wrote a version");
        }
        // A contract with rules left unchecked, when asked to, is checked on the rest.
        let out = refresh(
            d,
            "good.csv",
            &["--contract", "partial.yaml", "--allow-unenforced"],
        );
        assert_eq!(
            out.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("partial"));
    }

    /// Past `--unique-memory` the contract cannot tell: the version is written and stays
    /// unpromoted (exit 1). With `--allow-unenforced` it is promoted, said to be partial.
    #[cfg(feature = "contracts")]
    #[test]
    fn a_contract_that_cannot_finish_promotes_only_when_a_partial_check_is_allowed() {
        let dir = setup();
        let d = dir.path();
        let first = refresh(d, "good.csv", &["--contract", "orders.yaml"]);
        assert_eq!(first.status.code(), Some(0));
        let latest: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
        // The last row repeats an id: uniqueness would catch it, were it checked.
        std::fs::write(
            d.join("dup.csv"),
            "id,amount,currency\n1,9.5,USD\n2,0,EUR\n3,12,USD\n1,3,EUR\n",
        )
        .unwrap();
        let out = refresh(
            d,
            "dup.csv",
            &["--contract", "orders.yaml", "--unique-memory", "1"],
        );
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{err}");
        assert!(err.contains("could not tell"), "{err}");
        assert_eq!(versions(d), 2, "written, and left unpromoted");
        let head = lakeleto(d, &["info", "wd/marts/orders@latest", "-o", "json"]);
        assert!(String::from_utf8_lossy(&head.stdout).contains(latest["version"].as_str().unwrap()));

        let out = lakeleto(
            d,
            &[
                "create-table",
                "marts/orders",
                "--version",
                "--write-dir",
                "wd",
                "--file",
                "dup.csv",
                "--contract",
                "orders.yaml",
                "--unique-memory",
                "1",
                "--allow-unenforced",
            ],
        );
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            out.status.code(),
            Some(0),
            "{stdout}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            stdout.contains("partially: some contract rules were left unchecked"),
            "{stdout}"
        );
        assert!(
            stdout.contains("contract orders 1.0.0, model orders"),
            "{stdout}"
        );
        // Its record keeps that the contract's pass was partial, and what was left unchecked.
        let kept = record(d, 2);
        let contract = check(&kept, "contract").expect("a contract check");
        assert_eq!(contract["partial"], true, "{kept}");
        assert!(
            contract["reason"].as_str().unwrap().contains("unique"),
            "{kept}"
        );
    }

    /// Rows without a column the contract requires break it: a failed gate (exit 3), not an
    /// error.
    #[cfg(feature = "contracts")]
    #[test]
    fn a_version_missing_a_required_column_breaks_its_contract() {
        let dir = setup();
        let d = dir.path();
        std::fs::write(d.join("short.csv"), "id,amount\n1,9.5\n2,0\n").unwrap();
        let out = refresh(d, "short.csv", &["--contract", "orders.yaml"]);
        assert_eq!(
            out.status.code(),
            Some(3),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["state"], "unpromoted");
    }

    #[cfg(not(feature = "contracts"))]
    #[test]
    fn without_the_validator_a_contract_is_refused_before_anything_is_written() {
        let dir = setup();
        let out = refresh(dir.path(), "good.csv", &["--contract", "orders.yaml"]);
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("`contracts` feature"));
        assert_eq!(versions(dir.path()), 0);
    }

    #[test]
    fn a_contract_is_for_a_version() {
        let dir = setup();
        let out = lakeleto(
            dir.path(),
            &[
                "create-table",
                "t",
                "--write-dir",
                "wd",
                "--file",
                "good.csv",
                "--contract",
                "orders.yaml",
            ],
        );
        assert_eq!(out.status.code(), Some(2));
    }
}

// ---- the server -----------------------------------------------------------------------------

#[cfg(feature = "serve")]
mod server {
    use std::sync::Arc;

    use axum::body::{to_bytes, Body};
    use axum::http::{Request, StatusCode};
    use lakeleto::workspace::{LocalStore, WorkspaceStore};
    use tower::ServiceExt;

    use super::*;

    fn app(root: Option<&Path>, write_dir: Option<&Path>) -> axum::Router {
        let store_dir = tempfile::tempdir().unwrap().keep();
        let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(store_dir).unwrap());
        lakeleto::api::router_with_writes(
            engines(),
            10_000,
            None,
            root.map(|r| std::fs::canonicalize(r).unwrap()),
            true,
            store,
            write_dir.map(|w| WriteDir::open(w).unwrap()),
        )
    }

    async fn call(
        app: axum::Router,
        method: &str,
        uri: &str,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let req = Request::builder().method(method).uri(uri);
        let req = match body {
            Some(b) => req
                .header("content-type", "application/json")
                .body(Body::from(b.to_string())),
            None => req.body(Body::empty()),
        };
        let resp = app.oneshot(req.unwrap()).await.unwrap();
        let (status, headers) = (resp.status(), resp.headers().clone());
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        (
            status,
            headers,
            String::from_utf8_lossy(&bytes).into_owned(),
        )
    }

    fn q(path: &Path) -> String {
        url_escape(&path.display().to_string())
    }

    fn url_escape(s: &str) -> String {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'/' => {
                    (b as char).to_string()
                }
                _ => format!("%{b:02X}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn latest_is_served_and_the_export_names_the_version() {
        let (_d, wd) = write_dir();
        refresh(&wd, "marts/revenue", &batch(4, false));
        let second = refresh(&wd, "marts/revenue", &batch(5, false));
        let at = latest(&wd, "marts/revenue");

        let (st, _, body) = call(
            app(None, None),
            "GET",
            &format!("/v1/schema?path={}", q(&at)),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");
        let (st, headers, body) = call(
            app(None, None),
            "GET",
            &format!("/v1/export?path={}&fmt=csv", q(&at)),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert_eq!(body.lines().count(), 6, "a header and five rows: {body}");
        let mart = headers
            .get(lakeleto::protocol::MART_HEADER)
            .expect("the mart header")
            .to_str()
            .unwrap();
        assert_eq!(
            mart,
            format!("version=\"{}\", state=\"promoted\"", second.version)
        );
        let provenance = headers
            .get(lakeleto::protocol::PROVENANCE_HEADER)
            .unwrap()
            .to_str()
            .unwrap();
        assert!(
            provenance.contains(&format!("name=\"marts/revenue/{}\"", second.version)),
            "{provenance}"
        );

        // Withdrawn, it is still read by its name, and the export says it was withdrawn.
        let m = Mart::at(&wd.path().join("marts/revenue")).unwrap();
        m.withdraw(&second.version).unwrap();
        let (st, headers, _) = call(
            app(None, None),
            "GET",
            &format!(
                "/v1/export?path={}&fmt=csv",
                q(Path::new(&second.table.path))
            ),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(headers[lakeleto::protocol::MART_HEADER]
            .to_str()
            .unwrap()
            .contains("state=\"withdrawn\""));
        // A file that is no mart's version says nothing about one.
        let plain = wd.path().join("plain.csv");
        std::fs::write(&plain, "a\n1\n").unwrap();
        let (_, headers, _) = call(
            app(None, None),
            "GET",
            &format!("/v1/export?path={}&fmt=csv", q(&plain)),
            None,
        )
        .await;
        assert!(headers.get(lakeleto::protocol::MART_HEADER).is_none());
    }

    /// `HEAD /v1/export` answers as its `GET` does, short of the rows: the same headers, a mart
    /// version's `ETag` among them, and every refusal the `GET` makes.
    #[tokio::test]
    async fn a_head_of_an_export_answers_as_its_get_does_without_the_rows() {
        let (_d, wd) = write_dir();
        refresh(&wd, "marts/revenue", &batch(4, false));
        let second = refresh(&wd, "marts/revenue", &batch(5, false));
        let uri = format!(
            "/v1/export?path={}&fmt=parquet",
            q(&latest(&wd, "marts/revenue"))
        );
        let (st, head, body) = call(app(None, None), "HEAD", &uri, None).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body.is_empty(), "a HEAD with a body");
        let (st, get, body) = call(app(None, None), "GET", &uri, None).await;
        assert_eq!(st, StatusCode::OK);
        assert!(!body.is_empty());
        for name in [
            "content-type",
            "content-disposition",
            "etag",
            lakeleto::protocol::MART_HEADER,
            lakeleto::protocol::PROVENANCE_HEADER,
        ] {
            assert!(head.get(name).is_some(), "the HEAD has no {name}");
            assert_eq!(head.get(name), get.get(name), "{name}");
        }
        let etag = head["etag"].to_str().unwrap();
        assert!(
            etag.starts_with("W/\"") && etag.contains(&second.version),
            "{etag}"
        );
        let (_, again, _) = call(app(None, None), "HEAD", &uri, None).await;
        assert_eq!(again.get("etag"), head.get("etag"), "asked twice, it moved");

        // A file that is no mart's version: no validator, so a client reads it again each time.
        let plain = wd.path().join("plain.csv");
        std::fs::write(&plain, "a\n1\n").unwrap();
        let (st, head, _) = call(
            app(None, None),
            "HEAD",
            &format!("/v1/export?path={}&fmt=csv", q(&plain)),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(head.get("etag").is_none());
        assert!(head.get(lakeleto::protocol::MART_HEADER).is_none());

        // A table that is a directory, and a format this server does not write (answered as CSV):
        // the HEAD answers as the GET does.
        let parts = wd.path().join("parts");
        std::fs::create_dir(&parts).unwrap();
        std::fs::copy(&second.table.path, parts.join("part-0.parquet")).unwrap();
        for uri in [
            format!("/v1/export?path={}&fmt=parquet", q(&parts)),
            format!("/v1/export?path={}&fmt=xlsx", q(&plain)),
        ] {
            let (head, head_headers, _) = call(app(None, None), "HEAD", &uri, None).await;
            let (get, get_headers, body) = call(app(None, None), "GET", &uri, None).await;
            assert_eq!(get, StatusCode::OK, "{uri}: {body}");
            assert_eq!(head, get, "{uri}");
            assert_eq!(
                head_headers.get("content-type"),
                get_headers.get("content-type"),
                "{uri}"
            );
        }

        // Refused as its GET is refused, whatever the reason.
        let unpromoted = refresh(&wd, "marts/revenue", &batch(1, false));
        assert_eq!(unpromoted.state, State::Unpromoted);
        let empty = refresh(&wd, "marts/empty", &batch(2, false));
        Mart::at(&wd.path().join("marts/empty"))
            .unwrap()
            .withdraw(&empty.version)
            .unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let export = |path: &Path, rest: &str| format!("/v1/export?path={}{rest}", q(path));
        let with_token = || {
            let store_dir = tempfile::tempdir().unwrap().keep();
            let store: Arc<dyn WorkspaceStore> = Arc::new(LocalStore::at(store_dir).unwrap());
            lakeleto::api::router_with_writes(
                engines(),
                10_000,
                Some("sesame".to_string()),
                None,
                true,
                store,
                None,
            )
        };
        // Why, the server it is asked of, and the URI.
        type Case<'a> = (&'a str, Box<dyn Fn() -> axum::Router + 'a>, String);
        let cases: Vec<Case> = vec![
            (
                "unpromoted",
                Box::new(|| app(None, None)),
                export(Path::new(&unpromoted.table.path), ""),
            ),
            (
                "nothing promoted",
                Box::new(|| app(None, None)),
                export(&latest(&wd, "marts/empty"), ""),
            ),
            (
                "@latest of no mart",
                Box::new(|| app(None, None)),
                export(&latest(&wd, "plain"), ""),
            ),
            (
                "not there",
                Box::new(|| app(None, None)),
                export(&wd.path().join("gone.csv"), ""),
            ),
            (
                "no path",
                Box::new(|| app(None, None)),
                "/v1/export?fmt=csv".to_string(),
            ),
            (
                "out of --root",
                Box::new(|| app(Some(elsewhere.path()), None)),
                export(&latest(&wd, "marts/revenue"), ""),
            ),
            ("no token", Box::new(with_token), export(&plain, "")),
        ];
        for (why, router, uri) in &cases {
            let (head, _, _) = call(router(), "HEAD", uri, None).await;
            let (get, _, body) = call(router(), "GET", uri, None).await;
            assert_ne!(get, StatusCode::OK, "{why}: the GET answered: {body}");
            assert_eq!(head, get, "{why}: {body}");
        }
    }

    /// A mart version's `ETag` moves with what `<mart>@latest` reads, and never comes back to a
    /// value it had: a dashboard keeps the one it saw before it read the rows, so `@latest` falling
    /// back to a version it named before must not look like nothing moved.
    #[tokio::test]
    async fn the_etag_of_latest_moves_with_each_promotion_and_withdrawal_and_never_comes_back() {
        let (_d, wd) = write_dir();
        let first = refresh(&wd, "revenue", &batch(4, false));
        let uri = format!("/v1/export?path={}&fmt=parquet", q(&latest(&wd, "revenue")));
        let etag = || async {
            let (st, headers, body) = call(app(None, None), "HEAD", &uri, None).await;
            assert_eq!(st, StatusCode::OK, "{body}");
            headers["etag"].to_str().unwrap().to_string()
        };
        let one = etag().await;
        assert!(one.contains(&first.version), "{one}");

        let second = refresh(&wd, "revenue", &batch(5, false));
        let two = etag().await;
        assert!(two.contains(&second.version), "{two}");
        assert_ne!(one, two);

        // A refresh that fails its checks moves nothing.
        let refused = refresh(&wd, "revenue", &batch(1, false));
        assert_eq!(refused.state, State::Unpromoted);
        assert_eq!(etag().await, two);

        // Withdrawn, @latest reads the first version again, under a validator it never had.
        Mart::at(&wd.path().join("revenue"))
            .unwrap()
            .withdraw(&second.version)
            .unwrap();
        let three = etag().await;
        assert!(three.contains(&first.version), "{three}");
        assert_ne!(
            three, one,
            "@latest fell back, and its validator came back with it"
        );
        assert_ne!(three, two);

        // Read by its name, a withdrawn version's validator says so.
        let (_, headers, _) = call(
            app(None, None),
            "HEAD",
            &format!(
                "/v1/export?path={}&fmt=parquet",
                q(Path::new(&second.table.path))
            ),
            None,
        )
        .await;
        assert!(headers["etag"].to_str().unwrap().contains(".withdrawn."));
    }

    #[tokio::test]
    async fn an_unpromoted_version_and_a_mart_directory_are_refused_on_every_route() {
        let (_d, wd) = write_dir();
        refresh(&wd, "revenue", &batch(4, false));
        let bad = refresh(&wd, "revenue", &batch(1, false));
        let unpromoted = Path::new(&bad.table.path);
        for route in ["schema", "preview", "export", "profile"] {
            for format in ["", "&format=parquet"] {
                let uri = format!("/v1/{route}?path={}{format}", q(unpromoted));
                let (st, _, body) = call(app(None, None), "GET", &uri, None).await;
                assert_eq!(st, StatusCode::FORBIDDEN, "{uri}: {body}");
                assert!(body.contains("not promoted"), "{uri}: {body}");
            }
        }
        let dir = wd.path().join("revenue");
        for path in [dir.as_path(), wd.path()] {
            for format in ["", "&format=parquet"] {
                let uri = format!("/v1/preview?path={}{format}", q(path));
                let (st, _, body) = call(app(None, None), "GET", &uri, None).await;
                assert_eq!(st, StatusCode::BAD_REQUEST, "{uri}: {body}");
            }
        }
        // `@latest` on what is not a mart, and on a mart with nothing promoted.
        let (st, _, _) = call(
            app(None, None),
            "GET",
            &format!("/v1/preview?path={}", q(&wd.path().join("nothing@latest"))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        mart::open_in(&wd, "empty").unwrap();
        let (st, _, _) = call(
            app(None, None),
            "GET",
            &format!("/v1/preview?path={}", q(&latest(&wd, "empty"))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
    }

    /// Under `--root`, `@latest` inside it is served, and a mart reached through a symlink to
    /// outside it is not: the version it resolves to is checked like any other file.
    #[cfg(unix)]
    #[tokio::test]
    async fn latest_is_confined_to_the_root() {
        let (_d, wd) = write_dir();
        refresh(&wd, "revenue", &batch(4, false));
        let (st, _, body) = call(
            app(Some(wd.path()), None),
            "GET",
            &format!("/v1/preview?path={}", q(&latest(&wd, "revenue"))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");

        let root = tempfile::tempdir().unwrap();
        let link = root.path().join("revenue");
        std::os::unix::fs::symlink(wd.path().join("revenue"), &link).unwrap();
        let at = root.path().join(format!("revenue{}", mart::LATEST));
        let (st, _, body) = call(
            app(Some(root.path()), None),
            "GET",
            &format!("/v1/preview?path={}", q(&at)),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
        let uniform = "outside the server root";
        assert!(body.contains(uniform), "{body}");

        // Outside the root, whatever is there — a mart, nothing, a mart through a symlink to a
        // directory that is not one — the refusal is the same, told before anything is read.
        std::os::unix::fs::symlink(wd.path(), root.path().join("notamart")).unwrap();
        for path in [
            latest(&wd, "revenue"),
            latest(&wd, "nothing"),
            root.path().join(format!("notamart{}", mart::LATEST)),
        ] {
            let (st, _, body) = call(
                app(Some(root.path()), None),
                "GET",
                &format!("/v1/preview?path={}", q(&path)),
                None,
            )
            .await;
            assert_eq!(st, StatusCode::FORBIDDEN, "{}: {body}", path.display());
            assert!(body.contains(uniform), "{}: {body}", path.display());
        }
    }

    /// `GET /v1/mart` lists a mart's versions newest first, each with its state and the record
    /// that promoted it, the newest `limit` of `total`; `/v1/list` says which directory is a mart,
    /// and `/v1/engines` offers the endpoint. A mart with nothing to resolve lists too, with no
    /// `latest`. A directory that is not a mart is a 400, one that is not there a 404.
    #[tokio::test]
    async fn the_versions_of_a_mart_are_listed_over_http() {
        let (_d, wd) = write_dir();
        let first = refresh(&wd, "marts/revenue", &batch(4, false));
        let second = refresh(&wd, "marts/revenue", &batch(4, true));
        // Three of four rows gone: refused.
        let third = refresh(&wd, "marts/revenue", &batch(1, true));
        assert_eq!(third.state, State::Unpromoted);
        let dir = wd.path().join("marts/revenue");
        let get = |uri: String| async move {
            let (st, _, body) = call(app(None, None), "GET", &uri, None).await;
            let json = serde_json::from_str::<serde_json::Value>(&body).unwrap_or_default();
            (st, body, json)
        };

        let (st, body, v) = get(format!("/v1/mart?path={}", q(&dir))).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert_eq!(v["latest"], second.version);
        assert_eq!(v["total"], 3);
        let listed: Vec<(String, String)> = v["versions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|x| {
                (
                    x["version"].as_str().unwrap().to_string(),
                    x["state"].as_str().unwrap().to_string(),
                )
            })
            .collect();
        let pair = |v: &str, s: &str| (v.to_string(), s.to_string());
        assert_eq!(
            listed,
            [
                pair(&third.version, "unpromoted"),
                pair(&second.version, "promoted"),
                pair(&first.version, "promoted"),
            ]
        );
        assert!(v["versions"][0].get("promotion").is_none(), "{body}");
        let record = &v["versions"][1]["promotion"];
        assert_eq!(record["record"], 2);
        assert_eq!(record["baseline"], first.version);
        let gates: Vec<&str> = record["checks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["gate"].as_str().unwrap())
            .collect();
        assert_eq!(gates, ["schema", "row-count"]);
        assert_eq!(v["versions"][1]["path"], second.table.path);
        assert!(v["versions"][1]["bytes"].as_u64().is_some_and(|b| b > 0));

        let (st, _, v) = get(format!("/v1/mart?path={}&limit=1", q(&dir))).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            (v["versions"].as_array().unwrap().len(), &v["total"]),
            (1, &serde_json::json!(3))
        );

        let (st, body, v) = get(format!("/v1/list?dir={}", q(&wd.path().join("marts")))).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        let entry = v["entries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == "revenue")
            .cloned()
            .unwrap();
        assert_eq!(
            (&entry["kind"], &entry["format"]),
            (&serde_json::json!("dir"), &serde_json::json!("mart"))
        );

        let (_, _, v) = get("/v1/engines".to_string()).await;
        assert!(v["endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e.as_str().is_some_and(|e| e.starts_with("GET /v1/mart?"))));

        // Every promoted version withdrawn: nothing to resolve, and still listed.
        let m = Mart::at(&dir).unwrap();
        m.withdraw(&first.version).unwrap();
        m.withdraw(&second.version).unwrap();
        let (st, body, v) = get(format!("/v1/mart?path={}", q(&dir))).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(v["latest"].is_null(), "{body}");
        assert_eq!(v["versions"][1]["state"], "withdrawn");
        assert!(
            v["versions"][1]["withdrawn_at_ms"].as_i64().is_some(),
            "{body}"
        );

        let (st, body, _) = get(format!("/v1/mart?path={}", q(wd.path()))).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains("is not a mart"), "{body}");
        let (st, _, _) = get(format!("/v1/mart?path={}", q(&wd.path().join("nope")))).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
    }

    /// Under `--root`, a mart inside it is listed, and one reached through a symlink to outside it
    /// is refused as any read there is.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_versions_of_a_mart_outside_the_root_are_not_listed() {
        let (_d, wd) = write_dir();
        refresh(&wd, "revenue", &batch(4, false));
        let (st, _, body) = call(
            app(Some(wd.path()), None),
            "GET",
            &format!("/v1/mart?path={}", q(&wd.path().join("revenue"))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");

        let root = tempfile::tempdir().unwrap();
        let link = root.path().join("revenue");
        std::os::unix::fs::symlink(wd.path().join("revenue"), &link).unwrap();
        let (st, _, body) = call(
            app(Some(root.path()), None),
            "GET",
            &format!("/v1/mart?path={}", q(&link)),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("outside the server root"), "{body}");
    }

    /// Under `--root`, a mart and its versions are named from the root however the mart was asked
    /// for: by a relative path, by an absolute one, or through a symlink to the root. The names
    /// read back on the same server: a version opens, and the mart's `@latest` answers the export
    /// a dagpane file names, `GET` and `HEAD`. A root that is the mart names it `.`.
    #[cfg(unix)]
    #[tokio::test]
    async fn under_the_root_a_mart_is_named_from_it_and_its_names_read_back() {
        let (_d, wd) = write_dir();
        refresh(&wd, "marts/orders", &batch(4, false));
        let newest = refresh(&wd, "marts/orders", &batch(4, true));
        let dir = wd.path().join("marts/orders");
        let file = Path::new(&newest.table.path)
            .strip_prefix(&dir)
            .unwrap()
            .display()
            .to_string();
        let links = tempfile::tempdir().unwrap();
        let link = links.path().join("root");
        std::os::unix::fs::symlink(wd.path(), &link).unwrap();
        let canonical = std::fs::canonicalize(&dir).unwrap();
        let through_link = link.join("marts/orders");

        for (root, asked) in [
            (wd.path(), Path::new("marts/orders")),
            (wd.path(), canonical.as_path()),
            (wd.path(), dir.as_path()),
            (link.as_path(), Path::new("marts/orders")),
            (link.as_path(), through_link.as_path()),
        ] {
            let what = format!("--root {} asked {}", root.display(), asked.display());
            let server = app(Some(root), None);
            let (st, _, body) = call(
                server.clone(),
                "GET",
                &format!("/v1/mart?path={}", q(asked)),
                None,
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{what}: {body}");
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v["mart"], "marts/orders", "{what}: {body}");
            assert_eq!(v["latest"], newest.version, "{what}: {body}");
            let version = v["versions"][0]["path"].as_str().unwrap();
            assert_eq!(version, format!("marts/orders/{file}"), "{what}: {body}");

            let (st, _, body) = call(
                server.clone(),
                "GET",
                &format!("/v1/schema?path={}", q(Path::new(version))),
                None,
            )
            .await;
            assert_eq!(st, StatusCode::OK, "{what}: {body}");
            // What the web app's dagpane file names: the mart's `@latest` as Parquet, encoded as
            // frontend/test/dagpane.test.ts shows `martExportUrl` encoding it.
            let export = "/v1/export?fmt=parquet&path=marts%2Forders%40latest";
            for method in ["GET", "HEAD"] {
                let (st, headers, body) = call(server.clone(), method, export, None).await;
                assert_eq!(st, StatusCode::OK, "{what} {method}: {body}");
                assert!(headers.contains_key("etag"), "{what} {method}");
            }
        }

        // The mart is the root: it is `.`, and so are its names.
        let server = app(Some(&dir), None);
        let (st, _, body) = call(server.clone(), "GET", "/v1/mart?path=.", None).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["mart"], ".", "{body}");
        let version = v["versions"][0]["path"].as_str().unwrap();
        let (st, _, body) = call(
            server.clone(),
            "GET",
            &format!("/v1/schema?path={}", q(Path::new(version))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{version}: {body}");
        let export = "/v1/export?fmt=parquet&path=.%40latest";
        let (st, _, body) = call(server, "GET", export, None).await;
        assert_eq!(st, StatusCode::OK, "{body}");

        // Without a root, the mart is named as it was asked.
        let (st, _, body) = call(
            app(None, None),
            "GET",
            &format!("/v1/mart?path={}", q(&dir)),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["mart"], dir.display().to_string(), "{body}");
        assert_eq!(v["versions"][0]["path"], newest.table.path, "{body}");
    }

    #[tokio::test]
    async fn a_table_is_not_written_inside_a_mart_over_http() {
        let (_d, wd) = write_dir();
        refresh(&wd, "marts/revenue", &batch(2, false));
        let csv = wd.path().join("in.csv");
        std::fs::write(&csv, "a\n1\n").unwrap();
        let (st, _, body) = call(
            app(None, Some(wd.path())),
            "POST",
            "/v1/tables",
            Some(serde_json::json!({
                "name": "marts/revenue/v20991231T235959Z",
                "file": csv.display().to_string(),
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CONFLICT, "{body}");
        assert!(body.contains("inside the mart"), "{body}");
    }
    /// One server, running while the mart is refreshed: the next export of `@latest` is the new
    /// version's rows, not the old one's, and the listing still shows the directory and the
    /// versions in it.
    #[tokio::test]
    async fn a_running_server_serves_the_new_version_on_its_next_request() {
        let (_d, wd) = write_dir();
        refresh(&wd, "marts/revenue", &batch(4, false));
        let server = app(None, None);
        let at = latest(&wd, "marts/revenue");
        let export = |server: axum::Router| {
            let uri = format!("/v1/export?path={}&fmt=csv", q(&at));
            async move { call(server, "GET", &uri, None).await }
        };
        let (st, headers, before) = export(server.clone()).await;
        assert_eq!(st, StatusCode::OK, "{before}");
        assert_eq!(before.lines().count(), 5, "{before}");
        let first = headers[lakeleto::protocol::MART_HEADER].clone();

        let second = refresh(&wd, "marts/revenue", &batch(6, false));
        let (st, headers, after) = export(server.clone()).await;
        assert_eq!(st, StatusCode::OK, "{after}");
        assert_eq!(after.lines().count(), 7, "the new version's rows: {after}");
        assert_ne!(headers[lakeleto::protocol::MART_HEADER], first);
        assert!(headers[lakeleto::protocol::MART_HEADER]
            .to_str()
            .unwrap()
            .contains(&second.version));

        let (st, _, body) = call(
            server.clone(),
            "GET",
            &format!("/v1/list?dir={}", q(&wd.path().join("marts"))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body.contains("\"revenue\""), "{body}");
        let (st, _, body) = call(
            server,
            "GET",
            &format!("/v1/list?dir={}", q(&wd.path().join("marts/revenue"))),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(
            body.contains(&format!("{}.parquet", second.version)),
            "{body}"
        );
    }
}

// ---- check reports as a mart: data-quality history ------------------------------------------

#[cfg(feature = "parquet-out")]
mod dq_history {
    use std::path::Path;
    use std::process::{Command, Output};

    fn lakeleto(dir: &Path, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_lakeleto"))
            .args(args)
            .current_dir(dir)
            .output()
            .expect("lakeleto runs")
    }

    fn json(out: &Output) -> serde_json::Value {
        serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "{e}: {}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        })
    }

    /// Tonight's `orders`: `rows` rows, written as Parquet at `wd/orders_<night>.parquet`.
    fn orders(dir: &Path, night: u32, rows: usize) -> String {
        let mut text = "id,amount\n".to_string();
        for i in 0..rows {
            text.push_str(&format!("{i},{}\n", i * 3));
        }
        let csv = format!("orders_{night}.csv");
        std::fs::write(dir.join(&csv), text).unwrap();
        let name = format!("orders_{night}");
        let out = lakeleto(
            dir,
            &["create-table", &name, "--write-dir", "wd", "--file", &csv],
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        format!("wd/{name}.parquet")
    }

    /// The night's check of `table` against the baseline, its report kept as `reports/<night>.json`
    /// whatever the check found: a pipeline keeps the report of a check that failed, which is the
    /// one worth keeping.
    fn check(dir: &Path, night: u32, table: &str, extra: &[&str]) -> i32 {
        let mut args = vec![
            "check",
            table,
            "--baseline",
            "orders.baseline.json",
            "--update",
            "--fast",
            "-o",
            "json",
        ];
        args.extend_from_slice(extra);
        let out = lakeleto(dir, &args);
        // The whole report, on stdout, on a pass and on a failure alike.
        let report = json(&out);
        assert_eq!(report["version"], 1, "{report}");
        std::fs::create_dir_all(dir.join("reports")).unwrap();
        std::fs::write(dir.join(format!("reports/{night}.json")), &out.stdout).unwrap();
        out.status.code().unwrap()
    }

    /// The DQ mart rebuilt from the reports named, as JSON, and its exit code.
    fn record(dir: &Path, reports: &[&str]) -> (i32, serde_json::Value) {
        let mut args = vec![
            "create-table",
            "dq/checks",
            "--version",
            "--write-dir",
            "wd",
        ];
        args.push("--check-report");
        args.extend_from_slice(reports);
        args.extend_from_slice(&["-o", "json"]);
        let out = lakeleto(dir, &args);
        (out.status.code().unwrap(), json(&out))
    }

    fn latest(dir: &Path) -> Vec<serde_json::Value> {
        let out = lakeleto(
            dir,
            &["head", "wd/dq/checks@latest", "-n", "1000", "-o", "json"],
        );
        json(&out).as_array().cloned().unwrap()
    }

    /// Two nights of checks become a mart whose `@latest` holds both: the first night's check has
    /// no baseline and passes, the second finds rows gone and fails (exit 3), and its report is
    /// kept and recorded all the same. A rebuild that left a night out would lose history, and is
    /// not promoted.
    #[test]
    fn two_nights_of_checks_are_one_mart_that_holds_both() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir(d.join("wd")).unwrap();

        // Night 1: the first check, with no baseline yet. It writes one.
        let table = orders(d, 1, 10);
        assert_eq!(check(d, 1, &table, &[]), 0);
        let (code, first) = record(d, &["reports/1.json"]);
        assert_eq!(
            (code, first["state"].as_str()),
            (0, Some("promoted")),
            "{first}"
        );
        assert_eq!(
            latest(d).len(),
            5,
            "a row for each of the check's five gates"
        );

        // Night 2: half the rows are gone, and the table may be at most a week old.
        let table = orders(d, 2, 5);
        assert_eq!(check(d, 2, &table, &["--max-age", "7d"]), 3);
        let (code, second) = record(d, &["reports/1.json", "reports/2.json"]);
        assert_eq!(
            (code, second["state"].as_str()),
            (0, Some("promoted")),
            "{second}"
        );
        assert_eq!(second["baseline"], first["version"]);

        let rows = latest(d);
        assert_eq!(rows.len(), 10, "both nights' gates");
        let night = |r: &serde_json::Value| r["table_name"].as_str().unwrap().to_string();
        assert!(
            night(&rows[0]).ends_with("orders_1.parquet"),
            "{:?}",
            rows[0]
        );
        assert!(
            night(&rows[9]).ends_with("orders_2.parquet"),
            "{:?}",
            rows[9]
        );
        let gate = |n: usize| {
            let r = &rows[n];
            (
                r["gate"].as_str().unwrap().to_string(),
                r["gate_status"].as_str().unwrap().to_string(),
                r["check_status"].as_str().unwrap().to_string(),
            )
        };
        // The first night, skipped for want of a baseline; the second, its row drop a failure.
        assert_eq!(
            gate(1),
            ("row-count".into(), "skipped".into(), "pass".into())
        );
        assert_eq!(gate(6), ("row-count".into(), "fail".into(), "fail".into()));
        assert_eq!(rows[6]["row_count"], 5);
        assert_eq!(rows[6]["baseline_row_count"], 10);
        assert!(rows[1]["baseline_row_count"].is_null());
        assert_eq!(gate(9).0, "freshness");

        // Rebuilt from the second night alone, history would lose the first: not promoted, and
        // `@latest` keeps both nights.
        let (code, lost) = record(d, &["reports/2.json"]);
        assert_eq!(
            (code, lost["state"].as_str()),
            (3, Some("unpromoted")),
            "{lost}"
        );
        assert_eq!(latest(d).len(), 10);

        // The provenance names each report the version was made from, the first night first.
        let version = d.join(format!(
            "wd/dq/checks/{}.parquet",
            second["version"].as_str().unwrap()
        ));
        let provenance = lakeleto::table_out::read_provenance(&version)
            .unwrap()
            .unwrap();
        let lakeleto::table_out::Origin::Query { sql, tables } = provenance.from else {
            panic!("not a query origin: {:?}", provenance.from)
        };
        assert!(sql.is_none());
        let named: Vec<_> = tables
            .iter()
            .map(|t| (t.name.as_str(), t.path.as_str()))
            .collect();
        assert_eq!(
            named,
            [
                ("check_report", "reports/1.json"),
                ("check_report", "reports/2.json")
            ]
        );
        assert_eq!(provenance.rows, 10);
    }

    /// Every column selects by its own name, unquoted, so a dashboard's SQL can name it.
    #[cfg(feature = "sql")]
    #[test]
    fn every_column_of_the_history_selects_unquoted() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir(d.join("wd")).unwrap();
        let table = orders(d, 1, 3);
        assert_eq!(check(d, 1, &table, &[]), 0);
        assert_eq!(record(d, &["reports/1.json"]).0, 0);
        let columns = "checked_at, table_name, table_format, engine, check_status, gate, \
                       gate_status, partial, reason, details, row_count, baseline_row_count, \
                       baseline_at, updated_at";
        let sql = format!(
            "SELECT {columns} FROM t WHERE gate_status = 'skipped' AND NOT partial ORDER BY gate"
        );
        let out = lakeleto(
            d,
            &["query", &sql, "--file", "wd/dq/checks@latest", "-o", "csv"],
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8(out.stdout).unwrap();
        let mut lines = text.lines();
        // Every column, by its name: JSON would leave the nulls out.
        assert_eq!(
            lines.next(),
            Some(columns.replace(", ", ",").as_str()),
            "{text}"
        );
        // A first check skips every gate: no baseline, and no `--max-age`.
        assert_eq!(lines.count(), 5, "{text}");
    }
}
