//! Marts: a table refreshed by versions, none of them ever replaced (ADR-0003, "Decided:
//! refresh").
//!
//! A monthly pack or a live dashboard needs "revenue by month" to mean the latest good version,
//! which changes every run, while Lakeleto creates tables and never replaces one. A **mart** is a
//! directory of versions under the write directory, and `marts/revenue@latest` is how a reader
//! asks for the newest one that passed its checks:
//!
//! ```text
//! marts/revenue/
//!   .lakeleto-mart              says the directory is a mart
//!   v20261129T040000Z.parquet   a version: a new table, named by the second it was written
//!   v20261130T040000Z.parquet
//!   promoted/000001.json        a promotion record: which version, checked against which
//!   promoted/000002.json
//!   v20261130T040000Z.withdrawn a withdrawal
//! ```
//!
//! Every file is created once, by the create-only publish a table gets, and never replaced or
//! removed.
//!
//! - **Versions** are named by the UTC second they were written in, and the names only increase:
//!   a new one takes the later of the current second and the second after the newest version
//!   there, so a clock that steps back cannot sort a new version before an old one.
//! - **A promotion is a numbered record**, and the number is what promotions compete for. One
//!   reads the records, takes the version [`Mart::latest`] resolves to as its baseline, runs its
//!   checks against it, and creates the next-numbered record. If the number is taken, another
//!   promotion won: this one reads again, checks against the winner, and tries the next number, a
//!   few times at most. So two refreshes that overlap cannot both promote against one baseline.
//! - **`@latest`** is the version named by the highest-numbered record whose version is not
//!   withdrawn. Only a version that sorts after it may be promoted, so it is also the newest
//!   promoted version that is not withdrawn.
//! - **A version is promoted** when a record names it, **withdrawn** when it has a `.withdrawn`
//!   marker, and otherwise **unpromoted**: it failed its checks, or is still being checked.
//!   [`resolve_path`] serves an unpromoted version to no one who did not ask for it
//!   (`--unpromoted` on the CLI); a withdrawn one stays readable by its exact name, so a pack that
//!   pinned it still opens, and `@latest` never returns it.
//! - **Reading the mart's directory as one table** is refused, and so is reading a directory that
//!   holds one: a Parquet directory is read with every file under it, which would union every
//!   version.
//!
//! A record or a listing that cannot be read is an error: `@latest` never falls back to an older
//! version because it could not read a newer one's record.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::check::{Counting, Gate, GateName, Limits, Status};
use crate::engine::registry::EngineRegistry;
use crate::engine::RowStream;
use crate::error::{EngineError, Result};
use crate::source::{Format, Source};
use crate::table_out::{NewTable, Origin, WriteDir, MAX_NAME_PARTS};
use crate::RequestContext;

/// The hidden file that marks a directory as a mart.
pub const MARKER: &str = ".lakeleto-mart";

/// The directory, inside a mart, that holds its promotion records.
pub const RECORDS: &str = "promoted";

/// What a path ends in to name a mart's latest promoted version.
pub const LATEST: &str = "@latest";

/// The extension of a version's withdrawal marker.
const WITHDRAWN: &str = "withdrawn";

/// How many times a name or a promotion number is tried before giving up.
pub const ATTEMPTS: usize = 5;

/// A promotion: which version, checked against which and by what, when. Its file's number orders
/// it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Promotion {
    /// The record's number: its file is `promoted/<number, six digits>.json`.
    pub record: u64,
    /// The version promoted, `v<timestamp>`.
    pub version: String,
    /// The version it was checked against: what `@latest` resolved to when it was promoted.
    /// `None` for a mart's first.
    pub baseline: Option<String>,
    pub promoted_at_ms: i64,
    pub lakeleto_version: String,
    /// The checks it passed against `baseline`, in the order they ran. A version promoted with
    /// `--contract` has a `contract` check naming its contract; one promoted without it has none.
    #[serde(default)]
    pub checks: Vec<Passed>,
}

/// A check a promoted version passed, as its record keeps it: one of the gates its refresh
/// reported. Names and statuses are text, not the gates this Lakeleto knows, so a record that a
/// later Lakeleto writes with a gate added still reads here: `@latest` reads the records it passes,
/// and one it cannot read is an error.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Passed {
    /// `schema`, `row-count` or `contract`.
    pub gate: String,
    /// `pass`, or `skipped` when there was nothing to compare it with (a mart's first version).
    pub status: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<String>,
    /// Part of what the gate was asked went unchecked, and was accepted with `--allow-unenforced`:
    /// a contract's rules this checker cannot enforce, or its `unique` rules past
    /// `--unique-memory`. Its details say which.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial: bool,
    /// The contract a `contract` gate held the version to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<ContractRef>,
}

/// A data contract, as a promotion names it: its id and version, and the model the version was
/// checked as. They name the contract, not its text: a contract edited without a new version
/// reads the same here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContractRef {
    pub id: String,
    pub version: String,
    pub model: String,
}

/// What a version's checks came to, for [`Mart::promote`]: promote it, keeping the checks it
/// passed in its record, or refuse it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Promote(Vec<Passed>),
    Refuse,
}

/// The gates a version was checked by, and the contract one of them held it to, if any.
#[derive(Debug, Clone, Default)]
pub struct Checked {
    pub gates: Vec<Gate>,
    pub contract: Option<ContractRef>,
}

impl From<Vec<Gate>> for Checked {
    fn from(gates: Vec<Gate>) -> Checked {
        Checked {
            gates,
            contract: None,
        }
    }
}

impl Checked {
    /// The gates as a record keeps them.
    fn passed(&self) -> Vec<Passed> {
        self.gates
            .iter()
            .map(|g| Passed {
                gate: g.name.name().to_string(),
                status: g.status.name().to_string(),
                reason: g.reason.clone(),
                details: g.details.clone(),
                partial: g.partial,
                contract: self
                    .contract
                    .clone()
                    .filter(|_| g.name == GateName::Contract),
            })
            .collect()
    }
}

/// Where a version stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Promoted,
    Withdrawn,
    /// It failed its checks, or is still being checked.
    Unpromoted,
}

impl State {
    pub fn name(self) -> &'static str {
        match self {
            State::Promoted => "promoted",
            State::Withdrawn => "withdrawn",
            State::Unpromoted => "unpromoted",
        }
    }
}

/// What [`Mart::promote`] came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The version is promoted: `@latest` now resolves to it.
    Promoted(Promotion),
    /// Its checks against `baseline` failed: it stays, unpromoted.
    Refused { baseline: Option<String> },
}

/// A mart's directory.
#[derive(Debug, Clone)]
pub struct Mart {
    dir: PathBuf,
}

impl Mart {
    /// The mart at `dir`, or `None` when `dir` is not one.
    pub fn at(dir: &Path) -> Option<Mart> {
        dir.join(MARKER).is_file().then(|| Mart {
            dir: dir.to_path_buf(),
        })
    }

    /// Make `dir`, which must exist, a mart: create its marker, unless it is one already. A
    /// directory that is not a mart and already holds anything is refused: whatever is there was
    /// not written as a version.
    pub fn create(dir: &Path) -> Result<Mart> {
        if let Some(mart) = Mart::at(dir) {
            return Ok(mart);
        }
        // Hidden entries are not counted: another refresh making this a mart at the same moment
        // has its marker's temporary file (`.lakeleto.*.tmp`) here before the marker.
        let mut entries = std::fs::read_dir(dir)?;
        if entries.any(|e| e.is_ok_and(|e| !e.file_name().to_string_lossy().starts_with('.'))) {
            return Err(EngineError::Conflict(format!(
                "{} already holds files and is not a mart — a mart's directory holds only its \
                 versions; pick another name",
                dir.display()
            )));
        }
        let body = serde_json::json!({ "mart": 1 }).to_string();
        match crate::table_out::publish_file(dir, &dir.join(MARKER), body.as_bytes()) {
            Ok(()) => {}
            // Another writer made it a mart first: as good.
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(EngineError::Io(e)),
        }
        Ok(Mart {
            dir: dir.to_path_buf(),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Where the version `version` is.
    pub fn version_path(&self, version: &str) -> PathBuf {
        self.dir.join(format!("{version}.parquet"))
    }

    /// Every version's name, oldest first.
    pub fn versions(&self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            let Some(stem) = name.to_str().and_then(|n| n.strip_suffix(".parquet")) else {
                continue;
            };
            if parse_version(stem).is_some() {
                out.push(stem.to_string());
            }
        }
        out.sort();
        Ok(out)
    }

    /// Every promotion record, in number order. One that cannot be read is an error.
    pub fn promotions(&self) -> Result<Vec<Promotion>> {
        self.record_numbers()?
            .into_iter()
            .map(|n| self.record(n))
            .collect()
    }

    /// The numbers of the promotion records, lowest first.
    fn record_numbers(&self) -> Result<Vec<u64>> {
        let dir = self.dir.join(RECORDS);
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(EngineError::Io(e)),
        };
        let mut out = Vec::new();
        for entry in entries {
            let name = entry?.file_name();
            if let Some(number) = name
                .to_str()
                .and_then(|n| n.strip_suffix(".json"))
                .filter(|n| n.len() >= 6 && n.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|n| n.parse::<u64>().ok())
            {
                out.push(number);
            }
        }
        out.sort_unstable();
        Ok(out)
    }

    /// The promotion record numbered `number`. One that cannot be read, or says another number
    /// than its name, is an error.
    fn record(&self, number: u64) -> Result<Promotion> {
        let path = self.dir.join(RECORDS).join(format!("{number:06}.json"));
        let bad = |why: String| {
            EngineError::Other(format!(
                "the promotion record {} cannot be read ({why}): the mart's latest version is not \
                 known",
                path.display()
            ))
        };
        let text = std::fs::read_to_string(&path).map_err(|e| bad(e.to_string()))?;
        // Said without what is there: a link in a record's place can lead to any file.
        let record: Promotion = serde_json::from_str(&text).map_err(|e| {
            bad(format!(
                "it is no promotion record, from line {} column {} on",
                e.line(),
                e.column()
            ))
        })?;
        if record.record != number || parse_version(&record.version).is_none() {
            return Err(bad("it does not say what its name says".to_string()));
        }
        Ok(record)
    }

    /// How far the mart has come: the highest promotion record's number, and how many versions
    /// are withdrawn. A promotion raises the first and a withdrawal the second, and Lakeleto
    /// deletes neither, so the pair never goes back to a value it had: `@latest` falling back to
    /// a version it named before is told apart from never having moved. One listing of the
    /// records and one of the mart's directory; no record is read.
    pub fn generation(&self) -> Result<(u64, usize)> {
        let promoted = self.record_numbers()?.into_iter().max().unwrap_or(0);
        let marker = format!(".{WITHDRAWN}");
        let mut withdrawn = 0;
        for entry in std::fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            if name
                .to_str()
                .and_then(|n| n.strip_suffix(&marker))
                .is_some_and(|v| parse_version(v).is_some())
            {
                withdrawn += 1;
            }
        }
        Ok((promoted, withdrawn))
    }

    /// Whether `version` has been withdrawn. A marker that cannot be looked for is an error, not
    /// "not withdrawn": `@latest` must not return a withdrawn version because its marker could not
    /// be read.
    pub fn is_withdrawn(&self, version: &str) -> Result<bool> {
        Ok(self.withdrawal_path(version).try_exists()?)
    }

    fn withdrawal_path(&self, version: &str) -> PathBuf {
        self.dir.join(format!("{version}.{WITHDRAWN}"))
    }

    /// The version `@latest` resolves to: the one named by the highest-numbered record whose
    /// version is not withdrawn. `None` before the first promotion, or when every one is
    /// withdrawn.
    ///
    /// Records are read from the highest number down, and only as far as the first version not
    /// withdrawn, so a mart refreshed for years costs one listing and a record or two. One that
    /// cannot be read on the way is an error: `@latest` never passes over it to an older version.
    pub fn latest(&self) -> Result<Option<String>> {
        for number in self.record_numbers()?.into_iter().rev() {
            let record = self.record(number)?;
            if !self.is_withdrawn(&record.version)? {
                return Ok(Some(record.version));
            }
        }
        Ok(None)
    }

    fn latest_of(&self, records: &[Promotion]) -> Result<Option<String>> {
        for r in records.iter().rev() {
            if !self.is_withdrawn(&r.version)? {
                return Ok(Some(r.version.clone()));
            }
        }
        Ok(None)
    }

    /// Where `version` stands.
    ///
    /// Records are read from the highest number down, and only until one names a version older
    /// than `version`: below it, none names `version` unless `version` was withdrawn, which is
    /// told first. Each promotion's version is newer than `@latest` was, which is the newest
    /// version not withdrawn, so among the versions not withdrawn a higher record always names a
    /// newer one. A record that cannot be read on the way is an error.
    pub fn state(&self, version: &str) -> Result<State> {
        if self.is_withdrawn(version)? {
            return Ok(State::Withdrawn);
        }
        for number in self.record_numbers()?.into_iter().rev() {
            let record = self.record(number)?;
            if record.version == version {
                return Ok(State::Promoted);
            }
            if record.version.as_str() < version {
                break;
            }
        }
        Ok(State::Unpromoted)
    }

    /// The name the next version takes, writing at `now_ms`: the later of that second and the
    /// second after the newest version here.
    pub fn next_version(&self, now_ms: i64) -> Result<String> {
        let now = now_ms.div_euclid(1000);
        let after = self
            .versions()?
            .last()
            .and_then(|v| parse_version(v))
            .map_or(i64::MIN, |s| s + 1);
        Ok(version_name(now.max(after)))
    }

    /// Promote `version`, which must be here and unpromoted, if `check` passes it against the
    /// version `@latest` resolves to (`None` for the first). `check` answers
    /// [`Verdict::Promote`] with the checks it passed, which the record keeps,
    /// [`Verdict::Refuse`], or an error when it could not tell.
    ///
    /// The record is created only if its number is free; when another promotion takes it first,
    /// the records are read again and `check` runs again against the new baseline, [`ATTEMPTS`]
    /// times at most. A record keeps the checks of the run against the baseline it names.
    pub fn promote(
        &self,
        version: &str,
        mut check: impl FnMut(Option<&str>) -> Result<Verdict>,
    ) -> Result<Outcome> {
        if !self.version_path(version).is_file() {
            return Err(EngineError::Other(format!(
                "{} has no version {version}",
                self.dir.display()
            )));
        }
        let records_dir = self.dir.join(RECORDS);
        std::fs::create_dir_all(&records_dir)?;
        for _ in 0..ATTEMPTS {
            let records = self.promotions()?;
            if records.iter().any(|r| r.version == version) {
                return Err(EngineError::Conflict(format!(
                    "{version} is already promoted"
                )));
            }
            let latest = self.latest_of(&records)?;
            if let Some(latest) = latest.as_deref().filter(|l| version <= *l) {
                return Err(EngineError::Conflict(format!(
                    "{version} is not newer than {latest}, which `@latest` resolves to: only a \
                     newer version can be promoted, so that `@latest` stays the newest promoted"
                )));
            }
            let checks = match check(latest.as_deref())? {
                Verdict::Promote(checks) => checks,
                Verdict::Refuse => return Ok(Outcome::Refused { baseline: latest }),
            };
            let number = records.last().map_or(1, |r| r.record + 1);
            let record = Promotion {
                record: number,
                version: version.to_string(),
                baseline: latest,
                promoted_at_ms: crate::check::now_ms(),
                lakeleto_version: env!("CARGO_PKG_VERSION").to_string(),
                checks,
            };
            let body = serde_json::to_vec_pretty(&record)
                .map_err(|e| EngineError::Other(format!("encode a promotion record: {e}")))?;
            let dest = records_dir.join(format!("{number:06}.json"));
            match crate::table_out::publish_file(&records_dir, &dest, &body) {
                Ok(()) => return Ok(Outcome::Promoted(record)),
                // Another promotion took the number: check against it, and try the next.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(EngineError::Io(e)),
            }
        }
        Err(EngineError::Other(format!(
            "{ATTEMPTS} other promotions of {} won the number this one tried: it stays \
             unpromoted — run one refresh of a mart at a time",
            self.dir.display()
        )))
    }

    /// Withdraw `version`, which must be promoted: `@latest` falls back to the promoted version
    /// before it. `Ok(false)` when it was withdrawn already.
    pub fn withdraw(&self, version: &str) -> Result<bool> {
        match self.state(version)? {
            State::Withdrawn => return Ok(false),
            State::Unpromoted => {
                return Err(EngineError::Other(format!(
                    "{version} of {} is not promoted, so `@latest` never resolves to it — there is \
                     nothing to withdraw",
                    self.dir.display()
                )))
            }
            State::Promoted => {}
        }
        let body = serde_json::json!({
            "version": version,
            "withdrawn_at_ms": crate::check::now_ms(),
        })
        .to_string();
        match crate::table_out::publish_file(
            &self.dir,
            &self.withdrawal_path(version),
            body.as_bytes(),
        ) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(e) => Err(EngineError::Io(e)),
        }
    }
}

// ---- listing ---------------------------------------------------------------------------------

impl Mart {
    /// The mart's versions, newest first, [`LISTED_AT_MOST`] at most as `limit` asks, each with
    /// where it stands and the record that promoted it, and what `@latest` resolves to.
    ///
    /// The records are read once, all of them: a version's state is told from them as
    /// [`Mart::state`] tells it (a withdrawal first, then whether a record names it), and
    /// `@latest` as [`Mart::latest`] does. A record that cannot be read is an error, as it is for
    /// `@latest`: no version is listed as unpromoted for want of reading the record that
    /// promoted it. A mart with nothing promoted lists its versions, with no `latest`.
    pub fn listing(&self, limit: usize) -> Result<Listing> {
        let versions = self.versions()?;
        let records = self.promotions()?;
        let latest = self.latest_of(&records)?;
        let promoted: std::collections::HashMap<&str, &Promotion> =
            records.iter().map(|r| (r.version.as_str(), r)).collect();
        let mut listed = Vec::new();
        for version in versions.iter().rev().take(limit.clamp(1, LISTED_AT_MOST)) {
            let withdrawn = self.is_withdrawn(version)?;
            let promotion = promoted.get(version.as_str()).map(|r| (*r).clone());
            let state = if withdrawn {
                State::Withdrawn
            } else if promotion.is_some() {
                State::Promoted
            } else {
                State::Unpromoted
            };
            let path = self.version_path(version);
            listed.push(Listed {
                version: version.clone(),
                // The version file's own size, and only a regular file's. `symlink_metadata` does
                // not follow a link: one to outside `--root`, which no read lets through, would
                // otherwise report the size of whatever it points at.
                bytes: std::fs::symlink_metadata(&path)
                    .ok()
                    .filter(std::fs::Metadata::is_file)
                    .map(|m| m.len()),
                path: path.display().to_string(),
                state,
                promotion,
                // When, as its marker says; one that does not say leaves it untold. Whether it is
                // withdrawn is the marker's being there, as it is for every read.
                withdrawn_at_ms: withdrawn.then(|| self.withdrawal_time(version)).flatten(),
            });
        }
        Ok(Listing {
            mart: self.dir.display().to_string(),
            latest,
            total: versions.len(),
            versions: listed,
        })
    }

    /// When `version` was withdrawn, as its marker says.
    fn withdrawal_time(&self, version: &str) -> Option<i64> {
        let text = std::fs::read_to_string(self.withdrawal_path(version)).ok()?;
        serde_json::from_str::<serde_json::Value>(&text)
            .ok()?
            .get("withdrawn_at_ms")?
            .as_i64()
    }
}

/// The most versions [`Mart::listing`] lists: a mart refreshed hourly for a month, and the newest
/// of an older one's.
pub const LISTED_AT_MOST: usize = 1_000;

/// A mart's versions, as `GET /v1/mart` answers.
#[derive(Debug, Clone, Serialize)]
pub struct Listing {
    /// The mart's directory.
    pub mart: String,
    /// The version `@latest` resolves to; absent before the first promotion, or when every
    /// promoted version is withdrawn.
    pub latest: Option<String>,
    /// How many versions the mart holds. `versions` is the newest of them, as many as were asked.
    pub total: usize,
    pub versions: Vec<Listed>,
}

/// One version of a mart, as [`Mart::listing`] lists it.
#[derive(Debug, Clone, Serialize)]
pub struct Listed {
    /// `v<timestamp>`.
    pub version: String,
    /// Its file.
    pub path: String,
    /// `promoted`, `withdrawn`, or `unpromoted`: it failed its checks, or is still being checked.
    pub state: State,
    /// Its file's size, when it could be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// The record that promoted it: against which version, when, and the checks it passed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub promotion: Option<Promotion>,
    /// When it was withdrawn, when its marker says.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub withdrawn_at_ms: Option<i64>,
}

// ---- refreshing ------------------------------------------------------------------------------

/// The mart `name` under `wd`, made one if it is not yet: `name` is one or two parts, since its
/// versions take the third a table's name may have. A directory inside another mart is refused.
pub fn open_in(wd: &WriteDir, name: &str) -> Result<Mart> {
    if name.split('/').count() >= MAX_NAME_PARTS {
        return Err(EngineError::Other(format!(
            "a mart's name is 1 to {} `/`-separated parts, not `{name}`: its versions are the last \
             of the {MAX_NAME_PARTS} a table's name may have",
            MAX_NAME_PARTS - 1
        )));
    }
    let dir = wd.create_dir(name)?;
    if let Some(outer) = dir.ancestors().skip(1).find(|d| Mart::at(d).is_some()) {
        return Err(EngineError::Conflict(format!(
            "`{name}` would be inside the mart {}, which holds only its versions — pick a name \
             outside it",
            outer.display()
        )));
    }
    Mart::create(&dir)
}

/// What one refresh of a mart came to: `-o json` writes it as it is.
#[derive(Debug, Clone, Serialize)]
pub struct Refresh {
    /// The mart's directory.
    pub mart: String,
    /// The version written, `v<timestamp>`.
    pub version: String,
    pub table: NewTable,
    pub state: State,
    /// The promotion record's number, when it was promoted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub record: Option<u64>,
    /// The version it was checked against, when there was one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub baseline: Option<String>,
    /// The checks it was promoted or refused by.
    pub gates: Vec<Gate>,
    /// The contract its `contract` gate held it to, when one did (`--contract`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract: Option<ContractRef>,
    /// What `@latest` resolves to now.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest: Option<String>,
}

impl Refresh {
    /// `0` when the version was promoted, [`crate::check::EXIT_FAILED`] when its checks refused
    /// it.
    pub fn exit_code(&self) -> i32 {
        match self.state {
            State::Promoted => 0,
            _ => crate::check::EXIT_FAILED,
        }
    }
}

/// Refresh the mart `name` under `wd`: write a new version of `rows`, check it against the version
/// `@latest` resolves to with `check`, and promote it if every gate passes.
///
/// - `rows` is called once per name tried: a name another writer took first is never replaced,
///   so the rows are written again under the next name, [`ATTEMPTS`] times at most.
/// - `check` gets the mart, the version and the baseline (`None` for the first) and returns the
///   gates, with the contract one of them held the version to ([`Checked`]; a `Vec<Gate>` when
///   none did); any that failed refuse the promotion, and any that could not tell is an error,
///   the version left unpromoted either way. The record of a promotion keeps the gates it passed.
pub fn refresh<C: Into<Checked>>(
    wd: &WriteDir,
    name: &str,
    mut rows: impl FnMut() -> Result<RowStream>,
    from: Origin,
    mut check: impl FnMut(&Mart, &str, Option<&str>) -> Result<C>,
) -> Result<Refresh> {
    let mart = open_in(wd, name)?;
    let mut written = None;
    for _ in 0..ATTEMPTS {
        let version = mart.next_version(crate::check::now_ms())?;
        match wd.write_version(&format!("{name}/{version}"), rows()?, from.clone()) {
            Ok(table) => {
                written = Some((version, table));
                break;
            }
            // Another refresh took the name: the next one is a second later.
            Err(EngineError::Conflict(_)) => continue,
            Err(e) => return Err(e),
        }
    }
    let Some((version, table)) = written else {
        return Err(EngineError::Other(format!(
            "{ATTEMPTS} other writers took the version names this refresh of {} tried — run one \
             refresh of a mart at a time",
            mart.dir().display()
        )));
    };
    // The checks of the last run, which is the one against the baseline the outcome names.
    let mut checked = Checked::default();
    let outcome = mart.promote(&version, |baseline| {
        checked = check(&mart, &version, baseline)?.into();
        match crate::check::overall(&checked.gates) {
            Status::Pass | Status::Skipped => Ok(Verdict::Promote(checked.passed())),
            Status::Fail => Ok(Verdict::Refuse),
            Status::Unknown => Err(EngineError::Other(format!(
                "{version} of {} stays unpromoted: a check could not tell whether it passed ({})",
                mart.dir().display(),
                checked
                    .gates
                    .iter()
                    .filter(|g| g.status == Status::Unknown)
                    .map(|g| g.reason.as_str())
                    .collect::<Vec<_>>()
                    .join("; ")
            ))),
        }
    })?;
    let (state, record, baseline) = match outcome {
        Outcome::Promoted(p) => (State::Promoted, Some(p.record), p.baseline),
        Outcome::Refused { baseline } => (State::Unpromoted, None, baseline),
    };
    Ok(Refresh {
        mart: mart.dir().display().to_string(),
        latest: mart.latest()?,
        version,
        table,
        state,
        record,
        baseline,
        gates: checked.gates,
        contract: checked.contract,
    })
}

/// The checks a version is promoted by, against `baseline`: its columns ([`GateName::Schema`]:
/// none removed or changed) and its rows ([`GateName::RowCount`]: no more than
/// `max_row_drop_pct` percent fewer). Both are read from the Parquet footers, so a check costs no
/// scan. The first version has nothing to compare with, and passes.
pub fn gates(
    ctx: &RequestContext,
    engines: &EngineRegistry,
    mart: &Mart,
    version: &str,
    baseline: Option<&str>,
    max_row_drop_pct: u32,
) -> Result<Vec<Gate>> {
    let now = crate::check::now_ms();
    let measure = |v: &str| {
        let source = Source::with_format(mart.version_path(v), Format::Parquet);
        crate::check::measure(ctx, engines, &source, Counting::Footer, now)
    };
    let measured = measure(version)?;
    let base = baseline.map(measure).transpose()?;
    let limits = Limits {
        max_row_drop_pct,
        ..Limits::default()
    };
    let (gates, _) = crate::check::judge(
        &measured.fingerprint,
        base.as_ref().map(|b| &b.fingerprint),
        &limits,
        now,
        "the mart's first version: nothing to compare it with",
    );
    Ok(gates
        .into_iter()
        .filter(|g| matches!(g.name, GateName::Schema | GateName::RowCount))
        .collect())
}

/// A version's name for the UTC second `secs`: `v20261129T040000Z`.
pub fn version_name(secs: i64) -> String {
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (y, m, d) = civil_from_days(days);
    format!(
        "v{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
        sod / 3600,
        sod % 3600 / 60,
        sod % 60
    )
}

/// The UTC second a version's name says, or `None` for a name that is not a version's.
pub fn parse_version(name: &str) -> Option<i64> {
    let b = name.as_bytes();
    if b.len() != 17 || b[0] != b'v' || b[9] != b'T' || b[16] != b'Z' {
        return None;
    }
    let digits = |from: usize, to: usize| -> Option<i64> {
        let s = name.get(from..to)?;
        s.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| s.parse().ok())
            .flatten()
    };
    let (y, m, d) = (digits(1, 5)?, digits(5, 7)?, digits(7, 9)?);
    let (hh, mm, ss) = (digits(10, 12)?, digits(12, 14)?, digits(14, 16)?);
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh > 23 || mm > 59 || ss > 59 {
        return None;
    }
    let secs = days_from_civil(y, m, d) * 86_400 + hh * 3600 + mm * 60 + ss;
    // A day past its month's end (`0231`) would name another day: not a version's name.
    (version_name(secs) == name).then_some(secs)
}

/// Days since the epoch to a civil date (Howard Hinnant's algorithm).
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(month <= 2), month, day)
}

/// A civil date to days since the epoch (the inverse of [`civil_from_days`]).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The version `path` is, when it is one: its mart, its name and where it stands. A mart whose
/// records cannot be read is an error, not "not a version": an unpromoted version must not be
/// served because its state could not be told.
pub fn version_of(path: &Path) -> Result<Option<(Mart, String, State)>> {
    let Some(mart) = path.parent().and_then(Mart::at) else {
        return Ok(None);
    };
    let Some(version) = path
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| n.strip_suffix(".parquet"))
        .filter(|v| parse_version(v).is_some())
    else {
        return Ok(None);
    };
    let state = mart.state(version)?;
    Ok(Some((mart, version.to_string(), state)))
}

/// The version `path` is and whether it was withdrawn, for a read [`resolve_path`] already let
/// through to a caller that may not read unpromoted versions (every server): what it serves is
/// then promoted unless withdrawn, so no promotion record is read. `None` for a path that is no
/// mart's version.
pub fn served_version(path: &Path) -> Option<(String, State)> {
    let mart = Mart::at(path.parent()?)?;
    let version = path.file_name()?.to_str()?.strip_suffix(".parquet")?;
    parse_version(version)?;
    // A marker that cannot be looked for leaves the state untold: no header, not a wrong one.
    let state = if mart.is_withdrawn(version).ok()? {
        State::Withdrawn
    } else {
        State::Promoted
    };
    Some((version.to_string(), state))
}

/// What `path` names once marts have had their say, for the path catalog every read goes
/// through: `Some` with the version a `<mart>@latest` resolves to, `None` when the path stands as
/// it is, or a refusal.
///
/// - `<mart>@latest` is the mart's latest promoted version; a name ending in `@latest` that is not
///   a mart's is refused, as is one in an object store or a database, where no mart is kept.
/// - A mart's directory is refused, and so is a directory holding one (Delta and Iceberg tables,
///   read through their metadata, are not walked).
/// - An unpromoted version is refused unless `unpromoted` says the reader asked for one.
pub fn resolve_path(path: &Path, unpromoted: bool) -> Result<Option<PathBuf>> {
    resolve_path_with(path, unpromoted, None, true)
}

/// [`resolve_path`]. With `walk` false, a directory that holds a mart is left for the caller to
/// refuse in the walk it reads the directory by ([`crate::source::parquet_files_outside_marts`]),
/// as detection does, so that a directory read walks its tree once. Nothing outside `root`, where
/// the reader is confined to one, is walked, and no mart's record there is read.
pub(crate) fn resolve_path_with(
    path: &Path,
    unpromoted: bool,
    root: Option<&Path>,
    walk: bool,
) -> Result<Option<PathBuf>> {
    let Some(text) = path.to_str() else {
        return Ok(None);
    };
    if let Some(base) = text.strip_suffix(LATEST) {
        if crate::source::is_object_uri(base)
            || crate::source::is_database_uri(base)
            || crate::catalog::is_catalog_uri(base)
        {
            return Err(EngineError::Other(format!(
                "{text}: `@latest` names a mart, and marts are kept in a local write directory by \
                 `lakeleto create-table --version`, not in an object store, a database or a \
                 catalog"
            )));
        }
        let base = Path::new(base);
        let mart = Mart::at(base);
        if mart.is_some() {
            crate::confine::mart(root, base)?;
        }
        let Some(mart) = mart else {
            return Err(EngineError::Other(format!(
                "{} is not a mart, so it has no `@latest`: a mart is written by `lakeleto \
                 create-table <name> --version`",
                base.display()
            )));
        };
        return match mart.latest()? {
            Some(version) => Ok(Some(mart.version_path(&version))),
            None => Err(EngineError::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!(
                    "the mart {} has no promoted version, so `@latest` names none yet",
                    base.display()
                ),
            ))),
        };
    }
    if path.is_dir() {
        if Mart::at(path).is_some() {
            return Err(EngineError::Other(format!(
                "{} is a mart: read `{}{LATEST}` for its latest promoted version, or one of its \
                 versions by name",
                path.display(),
                path.display()
            )));
        }
        if walk {
            mart_within(root, path)?;
        }
        return Ok(None);
    }
    if let Some(mart) = path.parent().and_then(Mart::at) {
        crate::confine::mart(root, mart.dir())?;
    }
    if let Some((mart, version, State::Unpromoted)) = version_of(path)? {
        if !unpromoted {
            return Err(EngineError::Forbidden(format!(
                "{version} of the mart {} is not promoted: it failed its checks or is still being \
                 checked, so nothing serves it — inspect it with the CLI on the machine that holds \
                 it (`--unpromoted`)",
                mart.dir().display()
            )));
        }
    }
    Ok(None)
}

/// The refusal for reading `dir` as one table.
pub(crate) fn unread(dir: &Path, why: crate::source::Unread) -> EngineError {
    match why {
        crate::source::Unread::Mart(inner) => holds_mart(dir, &inner),
        crate::source::Unread::OutOfRoot => crate::confine::out_of_root(),
        crate::source::Unread::Tangled => EngineError::Other(format!(
            "{} is not read: its links lead to the same directories over and over, so that more than {} \
             entries were listed again",
            dir.display(),
            crate::shift::thousands(crate::source::LISTED_AGAIN as u64)
        )),
    }
}

/// The refusal for reading `dir`, which holds the mart `inner`, as one table.
fn holds_mart(dir: &Path, inner: &Path) -> EngineError {
    EngineError::Other(format!(
        "{} holds the mart {}, and read as one table it would read every version of it: read \
         the mart by `@latest` or by version instead",
        dir.display(),
        inner.display()
    ))
}

/// Refuse a `dir` with a mart in or under it, which a Parquet directory read of it would union:
/// found by the same walk that read makes, symlinked directories included. A Delta or Iceberg
/// table is read through its metadata, never walked, so neither is searched.
fn mart_within(root: Option<&Path>, dir: &Path) -> Result<()> {
    if dir.join("_delta_log").is_dir() || dir.join("metadata").is_dir() {
        return Ok(());
    }
    match crate::source::parquet_files_outside_marts(root, dir) {
        Ok(_) => Ok(()),
        Err(why) => Err(unread(dir, why)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mart() -> (tempfile::TempDir, Mart) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("revenue");
        std::fs::create_dir(&path).unwrap();
        let mart = Mart::create(&path).unwrap();
        (dir, mart)
    }

    /// A version file, as `create-table --version` would leave it (its bytes do not matter here).
    fn version(mart: &Mart, secs: i64) -> String {
        let v = version_name(secs);
        std::fs::write(mart.version_path(&v), b"PAR1").unwrap();
        v
    }

    const T: i64 = 1_796_000_000; // 2026-11-30T00:53:20Z

    /// A verdict that promotes, with no checks to keep.
    fn pass() -> Verdict {
        Verdict::Promote(Vec::new())
    }

    #[test]
    fn version_names_round_trip_and_sort_in_time() {
        assert_eq!(version_name(0), "v19700101T000000Z");
        assert_eq!(version_name(T), "v20261130T005320Z");
        for secs in [0, 59, 86_399, 951_782_400, T, 4_102_444_800] {
            let name = version_name(secs);
            assert_eq!(parse_version(&name), Some(secs), "{name}");
        }
        assert!(version_name(T) < version_name(T + 1));
        assert!(version_name(T + 86_399) < version_name(T + 86_400));
        for bad in [
            "v20260231T000000Z",
            "v20261301T000000Z",
            "v20261129T240000Z",
            "v2026112T0000000Z",
            "20261129T000000Z",
            "v20261129T000000",
            "v20261129t000000Z",
            "v+0261129T000000Z",
        ] {
            assert_eq!(parse_version(bad), None, "{bad}");
        }
    }

    /// A new version's name is the later of now and the second after the newest one, so a clock
    /// that steps back cannot sort it before the versions already there.
    #[test]
    fn version_names_only_increase() {
        let (_d, m) = mart();
        assert_eq!(m.next_version(T * 1000).unwrap(), version_name(T));
        version(&m, T + 100);
        assert_eq!(m.next_version(T * 1000).unwrap(), version_name(T + 101));
        assert_eq!(
            m.next_version((T + 500) * 1000 + 999).unwrap(),
            version_name(T + 500)
        );
    }

    /// Each promotion is checked against the one before it, and `@latest` follows the records;
    /// a version older than `@latest`, or promoted already, is refused; a failed check promotes
    /// nothing.
    #[test]
    fn promotions_are_checked_against_the_one_before() {
        let (_d, m) = mart();
        let (a, b, c) = (version(&m, T), version(&m, T + 10), version(&m, T + 20));
        assert_eq!(m.latest().unwrap(), None);

        let mut seen = Vec::new();
        let mut check = |base: Option<&str>| {
            seen.push(base.map(str::to_string));
            Ok(pass())
        };
        assert!(
            matches!(m.promote(&a, &mut check).unwrap(), Outcome::Promoted(p) if p.record == 1)
        );
        assert!(
            matches!(m.promote(&c, &mut check).unwrap(), Outcome::Promoted(p) if p.record == 2 && p.baseline.as_deref() == Some(a.as_str()))
        );
        assert_eq!(seen, vec![None, Some(a.clone())]);
        assert_eq!(m.latest().unwrap().as_deref(), Some(c.as_str()));

        // Older than @latest: refused before any check runs.
        let err = m
            .promote(&b, |_| panic!("not checked"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("not newer than"), "{err}");
        let err = m.promote(&c, |_| Ok(pass())).unwrap_err().to_string();
        assert!(err.contains("already promoted"), "{err}");

        // A failed check: the version stays, unpromoted, and @latest does not move.
        let d = version(&m, T + 30);
        assert_eq!(
            m.promote(&d, |_| Ok(Verdict::Refuse)).unwrap(),
            Outcome::Refused {
                baseline: Some(c.clone())
            }
        );
        assert_eq!(m.state(&d).unwrap(), State::Unpromoted);
        assert_eq!(m.latest().unwrap().as_deref(), Some(c.as_str()));
        assert_eq!(m.state(&c).unwrap(), State::Promoted);
    }

    /// Two promotions racing for one number cannot both win: the one that loses reads again,
    /// checks against the winner, and claims the next number.
    #[test]
    fn a_promotion_that_loses_its_number_rechecks_against_the_winner() {
        let (_d, m) = mart();
        let (base, rival, mine) = (version(&m, T), version(&m, T + 10), version(&m, T + 20));
        m.promote(&base, |_| Ok(pass())).unwrap();

        let mut baselines = Vec::new();
        let outcome = m
            .promote(&mine, |b| {
                baselines.push(b.map(str::to_string));
                if baselines.len() == 1 {
                    // While this one checks, another promotion takes record 2.
                    m.promote(&rival, |_| Ok(pass())).unwrap();
                }
                // Each run says what it was checked against.
                Ok(Verdict::Promote(vec![Passed {
                    gate: "schema".into(),
                    status: "pass".into(),
                    reason: format!("against {}", b.unwrap_or("nothing")),
                    details: Vec::new(),
                    partial: false,
                    contract: None,
                }]))
            })
            .unwrap();
        assert_eq!(baselines, vec![Some(base.clone()), Some(rival.clone())]);
        let Outcome::Promoted(p) = outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!((p.record, p.baseline.as_deref()), (3, Some(rival.as_str())));
        // The record keeps the checks of the run against the baseline it names, the winner's,
        // not the first run's, and reads back as it was written.
        let reasons: Vec<&str> = p.checks.iter().map(|c| c.reason.as_str()).collect();
        assert_eq!(reasons, vec![format!("against {rival}")]);
        assert_eq!(m.promotions().unwrap().last(), Some(&p));
        let records: Vec<String> = m
            .promotions()
            .unwrap()
            .into_iter()
            .map(|r| r.version)
            .collect();
        assert_eq!(records, vec![base, rival, mine]);
    }

    /// The rival promotes a version that sorts after this one: this one is then older than
    /// `@latest`, and refused rather than promoted behind it.
    #[test]
    fn a_rival_newer_version_wins_and_this_one_is_refused() {
        let (_d, m) = mart();
        let (mine, rival) = (version(&m, T), version(&m, T + 10));
        let err = m
            .promote(&mine, |_| {
                if m.latest().unwrap().is_none() {
                    m.promote(&rival, |_| Ok(pass())).unwrap();
                }
                Ok(pass())
            })
            .unwrap_err()
            .to_string();
        assert!(err.contains("not newer than"), "{err}");
        assert_eq!(m.latest().unwrap().as_deref(), Some(rival.as_str()));
    }

    /// A withdrawal is a create: `@latest` falls back to the promoted version before it, and the
    /// withdrawn one stays readable by name; withdrawing twice is not an error, and an unpromoted
    /// version has nothing to withdraw.
    #[test]
    fn withdrawing_falls_back_to_the_promotion_before() {
        let (_d, m) = mart();
        let (a, b, c) = (version(&m, T), version(&m, T + 10), version(&m, T + 20));
        m.promote(&a, |_| Ok(pass())).unwrap();
        m.promote(&b, |_| Ok(pass())).unwrap();
        assert!(m.withdraw(&b).unwrap());
        assert!(!m.withdraw(&b).unwrap(), "already withdrawn");
        assert_eq!(m.latest().unwrap().as_deref(), Some(a.as_str()));
        assert_eq!(m.state(&b).unwrap(), State::Withdrawn);
        assert!(m.withdraw(&c).is_err(), "not promoted");
        // A version newer than the withdrawn one is checked against what @latest is now.
        let mut base = None;
        m.promote(&c, |b| {
            base = b.map(str::to_string);
            Ok(pass())
        })
        .unwrap();
        assert_eq!(base.as_deref(), Some(a.as_str()));
        assert_eq!(m.latest().unwrap().as_deref(), Some(c.as_str()));
        assert!(m.withdraw(&a).unwrap());
        assert!(m.withdraw(&c).unwrap());
        assert_eq!(m.latest().unwrap(), None);
    }

    /// A record from a later Lakeleto, with a gate, a status and fields this one does not know,
    /// still reads, and so does one with no checks at all: `@latest` resolves past both.
    #[test]
    fn records_with_checks_this_lakeleto_does_not_know_still_read() {
        let (_d, m) = mart();
        let (a, b) = (version(&m, T), version(&m, T + 10));
        let records = m.dir().join(RECORDS);
        std::fs::create_dir_all(&records).unwrap();
        let record = |number: u64, v: &str, checks: serde_json::Value| {
            let mut body = serde_json::json!({
                "record": number, "version": v, "baseline": null, "promoted_at_ms": 0,
                "lakeleto_version": "9.0.0", "approved_by": "someone",
            });
            if !checks.is_null() {
                body["checks"] = checks;
            }
            std::fs::write(records.join(format!("{number:06}.json")), body.to_string()).unwrap();
        };
        record(1, &a, serde_json::Value::Null);
        assert_eq!(m.latest().unwrap().as_deref(), Some(a.as_str()));
        assert!(m.promotions().unwrap()[0].checks.is_empty());
        record(
            2,
            &b,
            serde_json::json!([{
                "gate": "approval", "status": "attested", "reason": "signed off", "by": "ci"
            }]),
        );
        assert_eq!(m.latest().unwrap().as_deref(), Some(b.as_str()));
        assert_eq!(m.promotions().unwrap()[1].checks[0].gate, "approval");
    }

    /// The listing tells each version as `state` does and `@latest` as `latest` does, from one
    /// read of the records: here after a withdrawal let a version older than a withdrawn one be
    /// promoted after it. Newest first, `limit` of them, out of `total`.
    #[test]
    fn a_listing_tells_every_version_as_state_does() {
        let (_d, m) = mart();
        let (a, b, c, d) = (
            version(&m, T),
            version(&m, T + 10),
            version(&m, T + 20),
            version(&m, T + 30),
        );
        m.promote(&a, |_| Ok(pass())).unwrap(); // record 1
        m.promote(&c, |_| Ok(pass())).unwrap(); // record 2
        assert!(m.withdraw(&c).unwrap());
        m.promote(&b, |_| Ok(pass())).unwrap(); // record 3, older than record 2's
                                                // d is written and never promoted.
        let listing = m.listing(100).unwrap();
        assert_eq!(listing.latest, m.latest().unwrap());
        assert_eq!(listing.latest.as_deref(), Some(b.as_str()));
        let order: Vec<&str> = listing
            .versions
            .iter()
            .map(|v| v.version.as_str())
            .collect();
        assert_eq!(order, [&d, &c, &b, &a]);
        assert_eq!(listing.total, 4);
        for v in &listing.versions {
            assert_eq!(v.state, m.state(&v.version).unwrap(), "{}", v.version);
            assert_eq!(v.path, m.version_path(&v.version).display().to_string());
            assert_eq!(v.bytes, Some(4));
        }
        let record = |v: &str| {
            listing
                .versions
                .iter()
                .find(|l| l.version == v)
                .and_then(|l| l.promotion.as_ref())
                .map(|p| p.record)
        };
        assert_eq!(
            (record(&a), record(&b), record(&c), record(&d)),
            (Some(1), Some(3), Some(2), None)
        );
        let withdrawn = listing.versions.iter().find(|l| l.version == c).unwrap();
        assert!(withdrawn.withdrawn_at_ms.is_some_and(|t| t > 0));
        // The newest `limit`, of all of them.
        let two = m.listing(2).unwrap();
        let order: Vec<&str> = two.versions.iter().map(|v| v.version.as_str()).collect();
        assert_eq!((order, two.total), (vec![d.as_str(), c.as_str()], 4));
    }

    /// A mart with nothing promoted lists its versions, with no `latest`; a withdrawal marker
    /// that does not say when is still a withdrawal; a record that cannot be read is an error that
    /// names it, never a version listed as unpromoted.
    #[test]
    fn a_listing_of_a_mart_with_nothing_promoted_and_one_it_cannot_read() {
        let (_d, m) = mart();
        let a = version(&m, T);
        version(&m, T + 10);
        let listing = m.listing(100).unwrap();
        assert_eq!(
            (listing.latest.as_deref(), listing.versions.len()),
            (None, 2)
        );
        assert!(listing
            .versions
            .iter()
            .all(|v| v.state == State::Unpromoted && v.promotion.is_none()));

        m.promote(&a, |_| Ok(pass())).unwrap();
        std::fs::write(m.withdrawal_path(&a), b"not json").unwrap();
        let listing = m.listing(100).unwrap();
        let first = listing.versions.iter().find(|v| v.version == a).unwrap();
        assert_eq!(
            (first.state, first.withdrawn_at_ms),
            (State::Withdrawn, None)
        );
        assert_eq!(listing.latest, None);

        std::fs::write(m.dir().join(RECORDS).join("000002.json"), b"{ half").unwrap();
        let err = m.listing(100).unwrap_err().to_string();
        assert!(err.contains("000002.json"), "{err}");
    }

    /// A version's size is its own file's, and only a regular file's. A version file that is a
    /// symlink — pointing outside `--root`, where no read of it is let through — is listed with no
    /// size, so the listing tells nothing of the file it points at. Lakeleto writes no symlinks.
    #[cfg(unix)]
    #[test]
    fn a_version_that_is_a_symlink_is_listed_without_the_size_of_what_it_points_at() {
        let (_d, m) = mart();
        let real = version(&m, T);
        let linked = version_name(T + 10);
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("payroll.parquet");
        std::fs::write(&secret, vec![0u8; 12_345]).unwrap();
        std::os::unix::fs::symlink(&secret, m.version_path(&linked)).unwrap();
        // And a directory named like a version: listed by its name, as any entry is, and with no
        // size, which for a directory would be its entry's.
        let dir_named = version_name(T + 20);
        std::fs::create_dir(m.version_path(&dir_named)).unwrap();

        let listing = m.listing(100).unwrap();
        // A symlinked version is still a version, and listed: versions are listed by name, and
        // every read confines whatever one resolves to. Only its size is withheld.
        let bytes = |v: &str| {
            listing
                .versions
                .iter()
                .find(|l| l.version == v)
                .unwrap_or_else(|| panic!("{v} is not listed"))
                .bytes
        };
        assert_eq!(bytes(&real), Some(4));
        assert_eq!(
            bytes(&linked),
            None,
            "a symlinked version reported the size of the file outside the mart"
        );
        assert_eq!(bytes(&dir_named), None, "a directory reported a size");
        // And the wire leaves it out, rather than saying a number.
        let json = serde_json::to_value(&listing).unwrap();
        let entry = json["versions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["version"] == linked.as_str())
            .unwrap();
        assert!(entry.get("bytes").is_none(), "{entry}");
    }

    /// A record that cannot be read leaves the latest version unknown, never an older one.
    #[test]
    fn an_unreadable_record_is_an_error_not_a_fallback() {
        let (_d, m) = mart();
        let a = version(&m, T);
        m.promote(&a, |_| Ok(pass())).unwrap();
        std::fs::write(m.dir().join(RECORDS).join("000002.json"), b"{ half").unwrap();
        let err = m.latest().unwrap_err().to_string();
        assert!(err.contains("000002.json"), "{err}");
        // Nor is a version whose state cannot be told served as if it were promoted.
        let b = version(&m, T + 10);
        assert!(resolve_path(&m.version_path(&b), false).is_err());
        // Nor a record that says another number than its name.
        std::fs::write(
            m.dir().join(RECORDS).join("000002.json"),
            serde_json::to_vec(&Promotion {
                record: 7,
                version: a.clone(),
                baseline: None,
                promoted_at_ms: 0,
                lakeleto_version: "x".into(),
                checks: Vec::new(),
            })
            .unwrap(),
        )
        .unwrap();
        assert!(m.latest().is_err());
    }

    /// `state` reads records only down to one naming an older version, and still tells every
    /// version right after a withdrawal let an older version be promoted after a newer one.
    #[test]
    fn a_version_is_told_by_the_records_above_it() {
        let (_d, m) = mart();
        let (a, c, b) = (version(&m, T), version(&m, T + 10), version(&m, T + 20));
        let between = version(&m, T + 5);
        let newest = version(&m, T + 30);
        m.promote(&a, |_| Ok(pass())).unwrap(); // record 1
        m.promote(&b, |_| Ok(pass())).unwrap(); // record 2
        m.withdraw(&b).unwrap();
        m.promote(&c, |_| Ok(pass())).unwrap(); // record 3, older than record 2's
        assert_eq!(m.latest().unwrap().as_deref(), Some(c.as_str()));
        assert_eq!(m.state(&a).unwrap(), State::Promoted);
        assert_eq!(m.state(&c).unwrap(), State::Promoted);
        assert_eq!(m.state(&b).unwrap(), State::Withdrawn);
        assert_eq!(m.state(&between).unwrap(), State::Unpromoted);
        assert_eq!(m.state(&newest).unwrap(), State::Unpromoted);
        // Below the record that stops it, an unreadable one is never reached; above it, it is an
        // error, never "unpromoted".
        std::fs::write(m.dir().join(RECORDS).join("000001.json"), b"{ half").unwrap();
        assert_eq!(m.state(&newest).unwrap(), State::Unpromoted);
        assert!(m.state(&between).is_err());
    }

    /// Another refresh making the directory a mart at the same moment leaves its marker's
    /// temporary file there first: that does not make the directory "already holds files".
    #[test]
    fn a_marker_being_written_does_not_stop_another_making_the_mart() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".lakeleto.123-00ff.tmp"), b"").unwrap();
        Mart::create(dir.path()).unwrap();
        assert!(Mart::at(dir.path()).is_some());
    }

    /// A directory holding files that are not versions does not become a mart.
    #[test]
    fn a_directory_with_files_is_not_made_a_mart() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("old.parquet"), b"PAR1").unwrap();
        let err = Mart::create(dir.path()).unwrap_err().to_string();
        assert!(err.contains("not a mart"), "{err}");
        assert!(Mart::at(dir.path()).is_none());
    }

    /// What a path names: `@latest` resolves; the mart, or a directory holding one, is refused;
    /// an unpromoted version only for a reader who asked; a withdrawn one by its name.
    #[test]
    fn paths_resolve_through_the_mart() {
        let (d, m) = mart();
        let (a, b, c) = (version(&m, T), version(&m, T + 10), version(&m, T + 20));
        let latest = d.path().join("revenue@latest");
        let err = resolve_path(&latest, false).unwrap_err().to_string();
        assert!(err.contains("no promoted version"), "{err}");

        m.promote(&a, |_| Ok(pass())).unwrap();
        m.promote(&b, |_| Ok(pass())).unwrap();
        assert_eq!(
            resolve_path(&latest, false).unwrap(),
            Some(m.version_path(&b))
        );
        m.withdraw(&b).unwrap();
        assert_eq!(
            resolve_path(&latest, false).unwrap(),
            Some(m.version_path(&a))
        );
        // A withdrawn version is still read by its name; an unpromoted one only when asked for.
        assert_eq!(resolve_path(&m.version_path(&b), false).unwrap(), None);
        let err = resolve_path(&m.version_path(&c), false).unwrap_err();
        assert!(matches!(err, EngineError::Forbidden(_)), "{err}");
        assert_eq!(resolve_path(&m.version_path(&c), true).unwrap(), None);

        // The mart's directory, and the directory above it: every version at once.
        let err = resolve_path(m.dir(), false).unwrap_err().to_string();
        assert!(err.contains("is a mart"), "{err}");
        let err = resolve_path(d.path(), false).unwrap_err().to_string();
        assert!(err.contains("holds the mart"), "{err}");

        // `@latest` on what is not a mart, or where no mart is kept.
        let err = resolve_path(&d.path().join("nothing@latest"), false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("is not a mart"), "{err}");
        let err = resolve_path(Path::new("s3://bucket/marts/revenue@latest"), false)
            .unwrap_err()
            .to_string();
        assert!(err.contains("local write directory"), "{err}");

        // Anything else stands as it is.
        let plain = d.path().join("plain.csv");
        std::fs::write(&plain, "a\n1\n").unwrap();
        assert_eq!(resolve_path(&plain, false).unwrap(), None);
    }
}
