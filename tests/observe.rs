//! `lakeleto observe`: a table's row count, size and last change sent to a Pulse monitor, against
//! a fake Pulse on this machine that records each request (the OpenLineage tests' endpoint).
#![cfg(feature = "observe")]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

#[path = "support/openlineage.rs"]
mod support;
use support::{endpoint, nothing_sent, sent};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use serde_json::{json, Value};

const TOKEN: &str = "dyt_pat_7c41e0a9";
const OPENLINEAGE_KEY: &str = "ol_key_3f9a71c2";
/// 2026-10-01T00:00:00Z: a last change nobody would mistake for the time of the run.
const CHANGED_MS: u64 = 1_790_812_800_000;
const CHANGED: &str = "2026-10-01T00:00:00.000Z";

fn arg(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// `lakeleto` with `args`, the doneyet and OpenLineage variables cleared but for an OpenLineage
/// key that must never go to Pulse, then `env`. Neither secret is ever printed.
fn run(args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lakeleto"));
    command
        .env_remove("LAKELETO_REMOTE_URL")
        .env_remove("DONEYET_API_URL")
        .env_remove("DONEYET_ADMIN_TOKEN")
        .env_remove("OPENLINEAGE_URL")
        .env("OPENLINEAGE_API_KEY", OPENLINEAGE_KEY)
        .args(args);
    for (k, v) in env {
        command.env(k, v);
    }
    let out = command.output().expect("lakeleto runs");
    let (stdout, stderr) = (
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    );
    for printed in [&stdout, &stderr] {
        assert!(!printed.contains(TOKEN), "the token was printed: {printed}");
        assert!(
            !printed.contains(OPENLINEAGE_KEY),
            "a key was printed: {printed}"
        );
    }
    (out.status.code().expect("an exit code"), stdout, stderr)
}

fn ids(rows: i64) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from((1..=rows).collect::<Vec<_>>())) as ArrayRef,
    )])
    .unwrap()
}

/// The file's last change, set to [`CHANGED_MS`].
fn changed_long_ago(path: &Path) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_millis(CHANGED_MS))
        .unwrap();
}

/// A Parquet file of `rows` rows, last changed at [`CHANGED_MS`].
fn parquet(dir: &Path, rows: i64) -> PathBuf {
    let path = dir.join("orders.parquet");
    let batch = ids(rows);
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    changed_long_ago(&path);
    path
}

#[test]
fn a_parquet_file_sends_its_count_size_and_last_change() {
    let dir = tempfile::tempdir().unwrap();
    let file = parquet(dir.path(), 3);
    let size = std::fs::metadata(&file).unwrap().len();
    let (url, rx) = endpoint(201);
    let (code, stdout, stderr) = run(
        &[
            "observe",
            arg(&file),
            "--monitor",
            "orders-daily",
            "--pulse",
            &url,
            "-o",
            "json",
        ],
        &[("DONEYET_ADMIN_TOKEN", TOKEN)],
    );
    assert_eq!(code, 0, "{stderr}");
    let got = sent(&rx, 1);
    let request = &got[0];
    assert_eq!(
        request.request_line,
        "POST /api/v1/pulse/monitors/orders-daily/observe HTTP/1.1"
    );
    assert_eq!(
        request.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert_eq!(request.header("content-type"), Some("application/json"));
    // The table's own last change, not the time of the run.
    let body = json!({"observed_at": CHANGED, "row_count": 3, "byte_size": size});
    assert_eq!(request.json(), body);
    // The OpenLineage key in the environment is OpenLineage's, and goes nowhere else.
    for (name, value) in &request.headers {
        assert!(!value.contains(OPENLINEAGE_KEY), "{name}");
    }
    let report: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["sent"], body);
    assert_eq!(report["not_sent"], json!({}));
    assert_eq!(report["monitor"], "orders-daily");
    assert_eq!(
        report["pulse"],
        format!("{url}/api/v1/pulse/monitors/orders-daily/observe")
    );
}

#[test]
fn a_csv_leaves_out_the_count_it_cannot_tell_and_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("orders.csv");
    std::fs::write(&file, "id\n1\n2\n").unwrap();
    changed_long_ago(&file);
    let (url, rx) = endpoint(201);
    // The server from DONEYET_API_URL, as doneyet's own CLI reads it; a slug is one segment.
    let (code, stdout, stderr) = run(
        &["observe", arg(&file), "--monitor", "team/orders"],
        &[
            ("DONEYET_API_URL", &format!("{url}/")),
            ("DONEYET_ADMIN_TOKEN", TOKEN),
        ],
    );
    assert_eq!(code, 0, "{stderr}");
    let got = sent(&rx, 1);
    assert_eq!(
        got[0].request_line,
        "POST /api/v1/pulse/monitors/team%2Forders/observe HTTP/1.1"
    );
    assert_eq!(
        got[0].json(),
        json!({"observed_at": CHANGED, "byte_size": "id\n1\n2\n".len()})
    );
    let line = stdout
        .lines()
        .find(|l| l.trim_start().starts_with("row_count"))
        .unwrap_or_else(|| panic!("{stdout}"));
    assert!(
        line.contains("not sent") && line.contains("counts no rows"),
        "{line}"
    );
}

#[test]
fn a_mart_at_latest_sends_the_version_it_names() {
    use lakeleto::mart;
    use lakeleto::table_out::{Origin, WriteDir};
    use lakeleto::{EngineRegistry, LocalReaderEngine, RequestContext, RowStream};

    let dir = tempfile::tempdir().unwrap();
    let wd = WriteDir::open(dir.path()).unwrap();
    let engines = EngineRegistry::new(Arc::new(LocalReaderEngine::default()));
    let ctx = RequestContext::detached();
    for rows in [4, 5] {
        let batch = ids(rows);
        mart::refresh(
            &wd,
            "sales",
            || {
                Ok(RowStream::from_batch(lakeleto::RowBatch {
                    schema: batch.schema(),
                    batches: vec![batch.clone()],
                }))
            },
            Origin::Query {
                sql: None,
                tables: Vec::new(),
            },
            |m, v, baseline| mart::gates(&ctx, &engines, m, v, baseline, 10),
        )
        .unwrap();
    }
    let latest = wd.path().join(format!("sales{}", mart::LATEST));
    let (url, rx) = endpoint(201);
    let (code, _, stderr) = run(
        &[
            "observe",
            arg(&latest),
            "--monitor",
            "sales",
            "--pulse",
            &url,
        ],
        &[("DONEYET_ADMIN_TOKEN", TOKEN)],
    );
    assert_eq!(code, 0, "{stderr}");
    let body = sent(&rx, 1)[0].json();
    // The version `@latest` names, every field known: what a pipeline's last step observes.
    assert_eq!(body["row_count"], 5, "{body}");
    assert!(body["byte_size"].as_u64().is_some_and(|n| n > 0), "{body}");
    assert!(
        body["observed_at"]
            .as_str()
            .is_some_and(|t| t.ends_with('Z')),
        "{body}"
    );
}

/// A command line, its environment, and what its refusal names.
type Case<'a> = (Vec<&'a str>, &'a [(&'a str, &'a str)], &'a str);

#[test]
fn what_would_misdirect_the_token_is_refused_before_anything_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    let file = parquet(dir.path(), 1);
    let (url, rx) = endpoint(201);
    let token = [("DONEYET_ADMIN_TOKEN", TOKEN)];
    let with_query = format!("{url}/?t=1");
    let cases: [Case; 6] = [
        // No token: refused before the table is read (this one does not exist).
        (
            vec![
                "observe",
                "missing.parquet",
                "--monitor",
                "m",
                "--pulse",
                &url,
            ],
            &[],
            "DONEYET_ADMIN_TOKEN",
        ),
        (
            vec!["observe", arg(&file), "--monitor", "m"],
            &token,
            "--pulse",
        ),
        (
            vec![
                "observe",
                arg(&file),
                "--monitor",
                "m",
                "--pulse",
                "http://pulse.example",
            ],
            &token,
            "plain http",
        ),
        (
            vec![
                "observe",
                arg(&file),
                "--monitor",
                "m",
                "--pulse",
                "https://ana:pw@pulse.example",
            ],
            &token,
            "credentials",
        ),
        (
            vec!["observe", arg(&file), "--monitor", "..", "--pulse", &url],
            &token,
            "slug",
        ),
        (
            vec![
                "observe",
                arg(&file),
                "--monitor",
                "m",
                "--pulse",
                &with_query,
            ],
            &token,
            "query",
        ),
    ];
    for (args, env, needle) in cases {
        let (code, _, stderr) = run(&args, env);
        assert_ne!(code, 0, "{args:?}");
        assert!(stderr.contains(needle), "{args:?}: {stderr}");
        assert!(!stderr.contains("pw@"), "{stderr}");
    }
    nothing_sent(&rx);
}

#[test]
fn what_pulse_refuses_is_named_by_its_status() {
    let dir = tempfile::tempdir().unwrap();
    let file = parquet(dir.path(), 1);
    for (status, needle) in [
        (401, "DONEYET_ADMIN_TOKEN"),
        (403, "may not write"),
        (404, "no monitor `orders-daily`"),
        (307, "redirect is not followed"),
        (500, "HTTP 500"),
    ] {
        let (url, rx) = endpoint(status);
        let (code, _, stderr) = run(
            &[
                "observe",
                arg(&file),
                "--monitor",
                "orders-daily",
                "--pulse",
                &url,
            ],
            &[("DONEYET_ADMIN_TOKEN", TOKEN)],
        );
        assert_ne!(code, 0, "{status}");
        assert!(stderr.contains(needle), "{status}: {stderr}");
        // Once, and not after the redirect.
        sent(&rx, 1);
    }
}
