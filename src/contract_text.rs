//! A contract's text, read within a size limit before Covenant parses it.
//!
//! Covenant 0.3 reads YAML with serde-saphyr and bounds what parsing it may hold
//! (GHSA-36qr-pvm3-2q86): an anchor keeps at most 10,000 events and 1 MiB of text for its aliases
//! to replay, a document's text with its aliases expanded is at most 8 MiB, and a document has at
//! most 250,000 nodes. Lakeleto walked each contract with serde_yaml before Covenant 0.2 read it,
//! to refuse one whose aliases expanded past bounds; with 0.3 that walk, and serde_yaml, are gone.
//! What stays here is the file: read up to [`MAX_BYTES`], as UTF-8 text.
//!
//! What reading a contract holds, measured by the tests with Lakeleto's counting allocator: an
//! alias bomb is refused holding 4 to 25 MiB; a contract of 249,000 values, just under the node
//! limit, reads holding 28 MiB; and a file at the size limit of one-letter values, the most nodes a
//! file can hold, is refused holding 28 MiB. The walk refused a bomb holding less, 0.1 to 1.2 MiB,
//! but held some 75 MiB for that last file before Covenant read anything.

use std::io::Read;
use std::path::Path;

use crate::error::{EngineError, Result};

/// The most a contract file may hold: 1 MiB.
pub const MAX_BYTES: u64 = 1024 * 1024;

/// The text of the contract at `path`.
///
/// # Errors
///
/// A file that does not read, is past [`MAX_BYTES`], or is not UTF-8.
pub fn read(path: &Path) -> Result<String> {
    let shown = crate::diff::visible(&path.display().to_string()).into_owned();
    let cannot =
        |e: std::io::Error| EngineError::Other(format!("cannot read the contract {shown}: {e}"));
    let file = std::fs::File::open(path).map_err(cannot)?;
    let mut bytes = Vec::new();
    file.take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(cannot)?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(EngineError::Other(format!(
            "the contract {shown} is larger than {} MiB, the most Lakeleto reads as a contract",
            MAX_BYTES >> 20
        )));
    }
    String::from_utf8(bytes).map_err(|_| {
        EngineError::Other(format!(
            "cannot read the contract {shown}: it is not UTF-8 text"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A contract of one model whose fields are `fields`, each a line of YAML under `fields:`.
    fn contract(fields: &str) -> String {
        format!("covenant: 1\nid: c\nversion: 1.0.0\nmodels:\n  m:\n    fields:\n{fields}")
    }

    /// One field allowing `values` one-letter values.
    fn allowing(values: usize) -> String {
        contract(&format!(
            "      f: {{type: string, allowed: [{}]}}\n",
            vec!["x"; values].join(",")
        ))
    }

    fn write(dir: &tempfile::TempDir, name: &str, text: &[u8]) -> std::path::PathBuf {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path
    }

    /// The contract at `path`, read as `check --contract` reads it.
    fn load(path: &Path) -> Result<()> {
        crate::check::prepare_contract(&crate::check::ContractArgs {
            path: path.to_path_buf(),
            model: None,
            allow_unenforced: true,
            unique_memory: crate::check::DEFAULT_UNIQUE_MEMORY,
        })
        .map(|_| ())
    }

    /// The contract at `path` read as `check --contract` reads it, and the most it held while it
    /// was.
    fn measured(path: &Path) -> (std::result::Result<(), String>, usize) {
        let (out, peak) = crate::alloc_watch::peak(|| load(path));
        (out.map_err(|e| e.to_string()), peak)
    }

    /// The contract at `path`, refused by Covenant's limits on what parsing YAML may hold, having
    /// held less than `bound` bytes.
    fn refused_within(path: &Path, bound: usize) {
        let (out, peak) = measured(path);
        let err = out.unwrap_err();
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(
            err.contains(&*name) && err.contains("too large or too complex"),
            "{err}"
        );
        assert!(peak < bound, "held {} KiB", peak >> 10);
    }

    /// 3,000 fields, each allowing one anchored list of 3,000 values: a 127 KB contract that
    /// expands to 9 million.
    #[test]
    fn one_anchor_aliased_in_every_field_is_refused_holding_a_bound() {
        let dir = tempfile::tempdir().unwrap();
        let mut fields = format!(
            "      f0: {{type: string, allowed: &a [{}]}}\n",
            vec!["x"; 3_000].join(",")
        );
        for i in 1..3_000 {
            fields.push_str(&format!("      f{i}: {{type: string, allowed: *a}}\n"));
        }
        let path = write(&dir, "wide.yaml", contract(&fields).as_bytes());
        refused_within(&path, 40 << 20);
    }

    /// Anchors nested ten deep, each a list of ten aliases of the one before: 10^10 values.
    #[test]
    fn nested_anchors_are_refused_holding_a_bound() {
        let dir = tempfile::tempdir().unwrap();
        let mut fields = format!(
            "      l0: {{type: string, allowed: &l0 [{}]}}\n",
            ["lol"; 10].join(",")
        );
        for i in 1..=9 {
            let aliases = vec![format!("*l{}", i - 1); 10].join(",");
            fields.push_str(&format!(
                "      l{i}: {{type: string, allowed: &l{i} [{aliases}]}}\n"
            ));
        }
        let path = write(&dir, "laughs.yaml", contract(&fields).as_bytes());
        refused_within(&path, 8 << 20);
    }

    /// One long string, anchored and allowed twenty times over: 10 MiB of text from 512 KiB.
    #[test]
    fn one_long_string_aliased_many_times_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let long = "x".repeat(512 * 1024);
        let fields = format!(
            "      f: {{type: string, allowed: [&a {long}, {}]}}\n",
            vec!["*a"; 19].join(",")
        );
        let path = write(&dir, "text.yaml", contract(&fields).as_bytes());
        refused_within(&path, 16 << 20);
    }

    #[test]
    fn a_file_past_the_size_limit_is_refused_unread() {
        let dir = tempfile::tempdir().unwrap();
        let text = format!(
            "covenant: 1\ndescription: {}\n",
            "x".repeat(MAX_BYTES as usize)
        );
        let path = write(&dir, "big.yaml", text.as_bytes());
        let err = load(&path).unwrap_err().to_string();
        assert!(
            err.contains("big.yaml") && err.contains("larger than 1 MiB"),
            "{err}"
        );
    }

    #[test]
    fn a_contract_that_is_not_utf8_is_refused_unread() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(&dir, "latin1.yaml", b"covenant: 1\nid: caf\xe9\n");
        let err = load(&path).unwrap_err().to_string();
        assert!(
            err.contains("latin1.yaml") && err.contains("not UTF-8"),
            "{err}"
        );
    }

    /// One-letter values give a file the most nodes it can hold: just under Covenant's limit, a
    /// contract reads; at the size limit, it is refused.
    #[test]
    fn files_of_tiny_values_are_read_or_refused_holding_a_bound() {
        let dir = tempfile::tempdir().unwrap();
        let under = write(&dir, "many.yaml", allowing(249_000).as_bytes());
        let (out, peak) = measured(&under);
        assert_eq!(out, Ok(()));
        assert!(peak < 48 << 20, "held {} KiB", peak >> 10);
        let text = allowing((MAX_BYTES as usize - 100) / 2);
        assert!(text.len() as u64 <= MAX_BYTES);
        let at_limit = write(&dir, "tiny.yaml", text.as_bytes());
        refused_within(&at_limit, 48 << 20);
    }

    /// A contract that reuses one anchor in every field, and merges another into each, reads.
    #[test]
    fn a_contract_reusing_one_anchor_in_every_field_reads() {
        let dir = tempfile::tempdir().unwrap();
        let mut fields = String::from("      f0: &text {type: string, required: true}\n");
        for i in 1..2_000 {
            fields.push_str(&format!("      f{i}: *text\n"));
        }
        fields.push_str("      g0: &base {type: integer}\n");
        for i in 1..100 {
            fields.push_str(&format!("      g{i}: {{<<: *base, required: true}}\n"));
        }
        let path = write(&dir, "anchors.yaml", contract(&fields).as_bytes());
        let (out, peak) = measured(&path);
        assert_eq!(out, Ok(()));
        assert!(peak < 4 << 20, "held {} KiB", peak >> 10);
    }

    /// A key given twice in one mapping is refused, where serde_yaml took the last.
    #[test]
    fn a_key_given_twice_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let text = contract("      f: {type: string}\n      f: {type: integer}\n");
        let path = write(&dir, "twice.yaml", text.as_bytes());
        let (out, _) = measured(&path);
        let err = out.unwrap_err();
        assert!(err.contains("duplicate mapping key `f`"), "{err}");
    }
}
