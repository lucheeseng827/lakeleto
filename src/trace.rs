//! A span's place in a trace, as W3C Trace Context carries it between processes: the
//! `traceparent` header, `00-<trace id>-<parent id>-<flags>`.
//!
//! It is plain data, in every build. A server built with `otel` ([`crate::otel`]) puts the span a
//! request is being answered in into its [`RequestContext`](crate::context::RequestContext), and
//! the remote engine passes it on to the server it asks, so that one trace runs across both. With
//! no tracing, nothing sets one and nothing reads one.

use std::fmt::Write as _;

/// The trace a span is in, the span itself, and whether the trace is being recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpanContext {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    /// The `sampled` flag. A caller that is not recording its trace asks that nothing be recorded
    /// for it here either.
    pub sampled: bool,
}

impl SpanContext {
    /// A `traceparent` header's value, by the W3C rule: version `00`, or a later one whose first
    /// four fields read as `00`'s do; a trace id and a parent id in lower-case hex, neither all
    /// zeros. `None` for anything else, which starts a new trace rather than continuing a broken
    /// one.
    pub fn parse_traceparent(value: &str) -> Option<SpanContext> {
        let value = value.trim_matches([' ', '\t']);
        let bytes = value.as_bytes();
        // ASCII, so that every slice below falls between characters.
        if bytes.len() < 55 || !value.is_ascii() {
            return None;
        }
        let version = hex_bytes::<1>(&value[0..2])?[0];
        if version == 0xff {
            return None;
        }
        // Version 00 is exactly 55 characters. A later version may carry more after a `-`.
        if (version == 0 && bytes.len() != 55) || (bytes.len() > 55 && bytes[55] != b'-') {
            return None;
        }
        if bytes[2] != b'-' || bytes[35] != b'-' || bytes[52] != b'-' {
            return None;
        }
        let trace_id = hex_bytes::<16>(&value[3..35])?;
        let span_id = hex_bytes::<8>(&value[36..52])?;
        let flags = hex_bytes::<1>(&value[53..55])?[0];
        if trace_id == [0; 16] || span_id == [0; 8] {
            return None;
        }
        Some(SpanContext {
            trace_id,
            span_id,
            sampled: flags & 1 == 1,
        })
    }

    /// This span as a `traceparent` header's value, so the next process continues the trace from
    /// it.
    pub fn traceparent(&self) -> String {
        format!(
            "00-{}-{}-{:02x}",
            self.trace_id_hex(),
            self.span_id_hex(),
            u8::from(self.sampled)
        )
    }

    pub fn trace_id_hex(&self) -> String {
        hex(&self.trace_id)
    }

    pub fn span_id_hex(&self) -> String {
        hex(&self.span_id)
    }
}

/// `bytes` in lower-case hex.
pub fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// `text`, exactly `2 * N` lower-case hex digits, as bytes. The rule allows no upper case.
fn hex_bytes<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; N];
    let (pairs, _) = digits.as_chunks::<2>();
    for (i, &[high, low]) in pairs.iter().enumerate() {
        out[i] = digit(high)? << 4 | digit(low)?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const PARENT: &str = "00f067aa0ba902b7";

    #[test]
    fn a_traceparent_reads_and_writes_back() {
        let header = format!("00-{TRACE}-{PARENT}-01");
        let span = SpanContext::parse_traceparent(&header).unwrap();
        assert_eq!(span.trace_id_hex(), TRACE);
        assert_eq!(span.span_id_hex(), PARENT);
        assert!(span.sampled);
        assert_eq!(span.traceparent(), header);
        let unsampled = SpanContext::parse_traceparent(&format!("00-{TRACE}-{PARENT}-00")).unwrap();
        assert!(!unsampled.sampled);
        // Only the sampled bit is read; the others are for later versions to define.
        assert!(
            SpanContext::parse_traceparent(&format!("00-{TRACE}-{PARENT}-09"))
                .unwrap()
                .sampled
        );
        // Surrounding blanks are not part of the value.
        assert!(SpanContext::parse_traceparent(&format!(" 00-{TRACE}-{PARENT}-01\t")).is_some());
    }

    #[test]
    fn a_later_version_is_read_as_far_as_00_goes() {
        let later = format!("01-{TRACE}-{PARENT}-01-what-comes-next");
        assert_eq!(
            SpanContext::parse_traceparent(&later)
                .unwrap()
                .span_id_hex(),
            PARENT
        );
        assert!(SpanContext::parse_traceparent(&format!("01-{TRACE}-{PARENT}-01")).is_some());
        assert!(SpanContext::parse_traceparent(&format!("01-{TRACE}-{PARENT}-01x")).is_none());
    }

    #[test]
    fn anything_else_starts_a_new_trace() {
        for bad in [
            String::new(),
            "garbage".to_string(),
            format!("ff-{TRACE}-{PARENT}-01"),
            format!("00-{TRACE}-{PARENT}-01-extra"),
            format!("00-{}-{PARENT}-01", "0".repeat(32)),
            format!("00-{TRACE}-{}-01", "0".repeat(16)),
            format!("00-{}-{PARENT}-01", TRACE.to_uppercase()),
            format!("00-{TRACE}-{PARENT}-0g"),
            format!("00_{TRACE}-{PARENT}-01"),
            format!("00-{TRACE}{PARENT}-01-"),
            format!("00-{}-{PARENT}-01", &TRACE[..31]),
            format!("0-{TRACE}-{PARENT}-01x"),
            format!("00-{}é-{PARENT}-01", &TRACE[..30]),
        ] {
            assert_eq!(SpanContext::parse_traceparent(&bad), None, "{bad:?}");
        }
    }
}
