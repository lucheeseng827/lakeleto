//! `lakeleto observe`: a table's row count, size and last change, sent to a Pulse monitor
//! (doneyet's freshness and volume watch) as one observation. The step a pipeline runs after it
//! writes the table. Feature `observe`.
//!
//! What is sent comes from the table's metadata and its listing, never from a scan:
//! - the rows a format counts in its own metadata: Parquet, Arrow and Avro files, Iceberg net of
//!   position deletes, Delta;
//! - the files' bytes;
//! - the table's last change as the observation's time, the watermark Pulse's freshness check
//!   reads. That is a table format's commit time, or else the files' latest modification.
//!
//! What a table cannot tell cheaply is left out and the output says why. Nothing is estimated:
//! Pulse's volume check skips an observation with no count, and an invented one would trip it.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::endpoint::{client, rfc3339_ms, Endpoint};
use crate::engine::{TableFiles, TableSchema};

/// The doneyet server, when `--pulse` does not name one: the variable doneyet's own CLI reads.
pub const URL_ENV: &str = "DONEYET_API_URL";
/// The token observations are sent with: a workspace owner's or admin's, or a workspace token.
/// Read from the environment only, never a flag, which would put it in argv.
pub const TOKEN_ENV: &str = "DONEYET_ADMIN_TOKEN";

/// One observation, as Pulse's `POST /api/v1/pulse/monitors/{slug}/observe` takes it. A field
/// left out is one the table could not tell.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Observation {
    /// RFC 3339. Left out under `--at-now`, when Pulse stamps it with its own clock.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub byte_size: Option<i64>,
}

/// What a run sent, where, and why each field it left out was left out.
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub monitor: String,
    /// The endpoint, as [`Endpoint::shown`] names it.
    pub pulse: String,
    pub sent: Observation,
    pub not_sent: BTreeMap<&'static str, String>,
}

/// The endpoint an observation for `monitor` goes to: `{server}/api/v1/pulse/monitors/{monitor}
/// /observe`, the server from `pulse` (`--pulse`), else [`URL_ENV`]. Held to [`Endpoint`]'s
/// rule, since the token goes with it; `Err` says why not, without repeating the address.
pub fn target(pulse: Option<&str>, monitor: &str) -> Result<Endpoint, String> {
    let server = match pulse {
        Some(flag) => flag.trim().to_string(),
        None => std::env::var(URL_ENV)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| format!("name the doneyet server: --pulse <url>, or set {URL_ENV}"))?,
    };
    if server.contains(['?', '#']) {
        return Err(format!(
            "the server's address carries a query or a fragment: give the bare address, as \
             {URL_ENV} holds it"
        ));
    }
    let slug = segment(monitor)?;
    let url = format!(
        "{}/api/v1/pulse/monitors/{slug}/observe",
        server.trim_end_matches('/')
    );
    Endpoint::parse_with(&url, TOKEN_ENV)
}

/// `monitor` as one path segment: every byte but the unreserved ones percent-encoded, `/`
/// included. A slug that is empty, `.` or `..`, or holds a control character, is refused: a
/// client would resolve a dot segment away and send the token to another route.
fn segment(monitor: &str) -> Result<String, String> {
    if monitor.is_empty() || monitor == "." || monitor == ".." {
        return Err("a monitor is named by its slug, and this is not one".to_string());
    }
    if monitor.chars().any(char::is_control) {
        return Err("a monitor's slug holds no control characters".to_string());
    }
    let mut out = String::with_capacity(monitor.len());
    for b in monitor.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    Ok(out)
}

/// The token from [`TOKEN_ENV`]. Pulse takes no observation without one, so its absence is
/// refused here, before the table is read.
pub fn token() -> Result<String, String> {
    std::env::var(TOKEN_ENV)
        .ok()
        .filter(|t| !t.trim().is_empty())
        .ok_or_else(|| {
            format!(
                "set {TOKEN_ENV}: Pulse takes an observation only with a workspace owner's or \
                 admin's token, or a workspace token"
            )
        })
}

/// The observation a table's schema and files make, and why each field left out was left out.
/// `at_now` leaves the time to Pulse's clock. Without it, a table whose last change is not known
/// is refused: an observation stamped now would say the table is fresh when nobody knows.
pub fn observation(
    schema: &TableSchema,
    files: &TableFiles,
    at_now: bool,
) -> Result<(Observation, BTreeMap<&'static str, String>), String> {
    let mut not_sent = BTreeMap::new();
    let observed_at =
        match (at_now, files.updated_ms) {
            (true, _) => {
                not_sent.insert(
                    "observed_at",
                    "--at-now: Pulse stamps the observation with its own clock".to_string(),
                );
                None
            }
            (false, Some(ms)) => Some(rfc3339_ms(ms)),
            (false, None) => return Err(
                "when the table last changed is not known (its format keeps no commit time, and \
                 its files no modification time): pass --at-now to have Pulse stamp the \
                 observation with its own clock"
                    .to_string(),
            ),
        };
    let mut count = |field: &'static str, value: Option<u64>, unknown: &str| match value {
        Some(n) => match i64::try_from(n) {
            Ok(n) => Some(n),
            Err(_) => {
                not_sent.insert(field, format!("{n} is more than Pulse can store"));
                None
            }
        },
        None => {
            not_sent.insert(field, unknown.to_string());
            None
        }
    };
    let row_count = count(
        "row_count",
        schema.row_count,
        "the table's metadata gives no row count, and observe counts no rows",
    );
    let byte_size = count(
        "byte_size",
        files.bytes,
        "the size of every one of the table's files is not known",
    );
    Ok((
        Observation {
            observed_at,
            row_count,
            byte_size,
        },
        not_sent,
    ))
}

/// POST `observation` to `to` with `token`. `Err` is the status and what it most likely means,
/// never the response's body or the URL.
pub fn send(
    to: &Endpoint,
    token: &str,
    observation: &Observation,
    monitor: &str,
) -> Result<(), String> {
    let body = serde_json::to_vec(observation).map_err(|e| e.to_string())?;
    let response = client(to)?
        .post(&to.url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .bearer_auth(token)
        .body(body)
        .send()
        .map_err(|e| e.without_url().to_string())?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let code = status.as_u16();
    Err(match code {
        300..=399 => format!("HTTP {code}: a redirect is not followed"),
        401 => format!("HTTP {code}: the server did not take the token in {TOKEN_ENV}"),
        403 => format!(
            "HTTP {code}: the token may not write to Pulse (a workspace owner's or admin's \
             token, or a workspace token, may)"
        ),
        404 => format!(
            "HTTP {code}: no monitor `{monitor}` in the token's workspace, or the address is \
             not the doneyet server's (as {URL_ENV} holds it, without /api/v1)"
        ),
        400 | 422 => format!("HTTP {code}: Pulse refused the observation"),
        _ => format!("HTTP {code}"),
    })
}

/// The report as text: one line per field, sent or why not.
pub fn render_text(report: &Report) -> String {
    let mut out = format!(
        "sent to Pulse monitor `{}` ({})\n",
        report.monitor, report.pulse
    );
    let fields = [
        ("observed_at", report.sent.observed_at.clone()),
        ("row_count", report.sent.row_count.map(|n| n.to_string())),
        ("byte_size", report.sent.byte_size.map(|n| n.to_string())),
    ];
    for (field, value) in fields {
        let shown = match value {
            Some(v) => v,
            None => format!(
                "not sent: {}",
                report
                    .not_sent
                    .get(field)
                    .map_or("not known", String::as_str)
            ),
        };
        out.push_str(&format!("  {field:<12} {shown}\n"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(rows: Option<u64>) -> TableSchema {
        serde_json::from_value(serde_json::json!({
            "source": "t", "format": "parquet", "engine": "local",
            "row_count": rows, "columns": []
        }))
        .unwrap()
    }

    #[test]
    fn a_monitor_is_one_path_segment() {
        assert_eq!(segment("orders-daily").unwrap(), "orders-daily");
        assert_eq!(segment("a/b c%").unwrap(), "a%2Fb%20c%25");
        assert_eq!(segment("../admin").unwrap(), "..%2Fadmin");
        for bad in ["", ".", "..", "a\nb", "a\u{1b}[2J"] {
            assert!(segment(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_target_is_the_servers_observe_route() {
        let to = target(Some("https://doneyet.example/"), "orders").unwrap();
        assert_eq!(
            to.shown(),
            "https://doneyet.example/api/v1/pulse/monitors/orders/observe"
        );
        let to = target(Some("http://127.0.0.1:3001"), "a/b").unwrap();
        assert_eq!(
            to.shown(),
            "http://127.0.0.1:3001/api/v1/pulse/monitors/a%2Fb/observe"
        );
        for bad in [
            "https://doneyet.example/?x=1",
            "https://doneyet.example/#f",
            "http://doneyet.example",
            "https://ana:pw@doneyet.example",
            "doneyet.example",
        ] {
            let why = target(Some(bad), "orders").unwrap_err();
            assert!(!why.contains("pw") && !why.contains("x=1"), "{bad}: {why}");
        }
    }

    #[test]
    fn the_observation_is_the_tables_metadata() {
        let files = TableFiles {
            files: Some(2),
            bytes: Some(2048),
            updated_ms: Some(1_790_812_800_123),
        };
        let (sent, not_sent) = observation(&schema(Some(10)), &files, false).unwrap();
        assert_eq!(
            sent,
            Observation {
                observed_at: Some("2026-10-01T00:00:00.123Z".to_string()),
                row_count: Some(10),
                byte_size: Some(2048),
            }
        );
        assert!(not_sent.is_empty());
        // No count, no size: left out and said so, never estimated.
        let unknown = TableFiles {
            bytes: None,
            ..files
        };
        let (sent, not_sent) = observation(&schema(None), &unknown, false).unwrap();
        assert_eq!((sent.row_count, sent.byte_size), (None, None));
        assert_eq!(
            not_sent.keys().copied().collect::<Vec<_>>(),
            ["byte_size", "row_count"]
        );
        // More than Pulse's i64 holds.
        let (sent, not_sent) = observation(&schema(Some(u64::MAX)), &files, false).unwrap();
        assert_eq!(sent.row_count, None);
        assert!(not_sent["row_count"].contains("more than"));
    }

    #[test]
    fn an_unknown_last_change_is_refused_unless_at_now() {
        let files = TableFiles {
            files: None,
            bytes: None,
            updated_ms: None,
        };
        assert!(observation(&schema(Some(1)), &files, false)
            .unwrap_err()
            .contains("--at-now"));
        let (sent, not_sent) = observation(&schema(Some(1)), &files, true).unwrap();
        assert_eq!(sent.observed_at, None);
        assert!(not_sent.contains_key("observed_at"));
        // --at-now wins over a known last change.
        let known = TableFiles {
            updated_ms: Some(0),
            ..files
        };
        let (sent, _) = observation(&schema(Some(1)), &known, true).unwrap();
        assert_eq!(sent.observed_at, None);
        assert_eq!(serde_json::to_string(&sent).unwrap(), r#"{"row_count":1}"#);
    }
}
