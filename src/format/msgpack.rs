//! MessagePack (`.msgpack`) as JSON text, for the JSON reader ([`super::transcode`]).
//!
//! A file is one value or many back to back, as a stream of records is written. Each top-level
//! value becomes one line of JSON:
//!
//! - nil, booleans, integers and strings as themselves;
//! - a float as its shortest text, a 32-bit float as the shortest text of that `f32` (`0.1`, not
//!   the `f64` it widens to), and NaN or an infinity as `null`, which JSON has in their place;
//! - binary as lower-case hex;
//! - the timestamp extension as an RFC 3339 string in UTC, or its seconds since the epoch if it
//!   falls outside the years 0000 to 9999, which RFC 3339 cannot write;
//! - any other extension as `{"type": <its type>, "data": "<hex>"}`.
//!
//! A map key that is not a string is written as its JSON text, quoted: an integer key `1` is the
//! column `"1"`. A map with two keys of one column name, a key written twice or `1` and `"1"`, is
//! refused, naming it. A key that is an array, a map or an extension other than a timestamp has
//! no column name and is refused.
//!
//! It is read a step at a time, nothing held but the containers open around the next value. A
//! length is never allocated for: a string is copied as its bytes arrive, so a header that claims
//! four gigabytes costs what the file actually holds.

use std::io::BufRead;

use super::transcode::{Kind, Pump, Source, Steps, Verdict, Writer};

/// `raw`, MessagePack, as JSON text.
pub(crate) fn text<'a>(
    raw: Box<dyn BufRead + Send + 'a>,
    verdict: &'a Verdict,
) -> Box<dyn BufRead + Send + 'a> {
    Box::new(Pump::new(
        Source::new(raw, verdict, Kind::MsgPack),
        Values::default(),
    ))
}

/// Where the reading is: at the next value's header, or partway through a string's bytes.
#[derive(Debug, Default)]
enum Values {
    #[default]
    Header,
    /// A text string, this many bytes of it left.
    Text(u64),
    /// Binary or an extension's data, this many bytes of it left.
    Bytes(u64),
}

impl Steps for Values {
    fn step(&mut self, src: &mut Source<'_>, w: &mut Writer) -> std::io::Result<bool> {
        match *self {
            Values::Header => return header(self, src, w),
            Values::Text(left) => {
                let at = src.pos;
                let data = src.peek(left)?;
                if data.is_empty() {
                    return Err(src.invalid_at(at, "the input ends inside a string"));
                }
                let n = data.len();
                let wrote = w.utf8(data);
                src.advance(n);
                wrote.map_err(|r| src.refused(at, r))?;
                *self = Values::Text(left - n as u64);
            }
            Values::Bytes(left) => {
                let at = src.pos;
                let data = src.peek(left)?;
                if data.is_empty() {
                    return Err(src.invalid_at(at, "the input ends inside binary data"));
                }
                let n = data.len();
                w.hex(data);
                src.advance(n);
                *self = Values::Bytes(left - n as u64);
            }
        }
        if matches!(*self, Values::Text(0) | Values::Bytes(0)) {
            let at = src.pos;
            w.close_string().map_err(|r| src.refused(at, r))?;
            *self = Values::Header;
        }
        Ok(true)
    }
}

/// Read the next value's header and write what it settles: a scalar whole, the opening of a
/// container, or the opening of a string whose bytes the next steps copy.
fn header(state: &mut Values, src: &mut Source<'_>, w: &mut Writer) -> std::io::Result<bool> {
    let at = src.pos;
    let Some(b) = src.byte()? else {
        if w.at_top() {
            return Ok(false);
        }
        return Err(src.invalid_at(at, "the input ends inside an array or a map"));
    };
    let open = |w: &mut Writer, src: &Source<'_>, map: bool, len: u64| {
        w.open(map, Some(len)).map_err(|r| src.refused(at, r))
    };
    match b {
        0x00..=0x7f => w.int(b),
        0x80..=0x8f => open(w, src, true, u64::from(b & 0x0f))?,
        0x90..=0x9f => open(w, src, false, u64::from(b & 0x0f))?,
        0xa0..=0xbf => text_of(state, w, u64::from(b & 0x1f)),
        0xc0 => w.scalar(b"null"),
        0xc1 => return Err(src.invalid_at(at, "byte 0xc1 is not a MessagePack value")),
        0xc2 => w.scalar(b"false"),
        0xc3 => w.scalar(b"true"),
        0xc4 => bytes_of(
            state,
            w,
            u64::from(u8::from_be_bytes(src.exact("a length")?)),
        ),
        0xc5 => bytes_of(
            state,
            w,
            u64::from(u16::from_be_bytes(src.exact("a length")?)),
        ),
        0xc6 => bytes_of(
            state,
            w,
            u64::from(u32::from_be_bytes(src.exact("a length")?)),
        ),
        0xc7 => {
            let len = u8::from_be_bytes(src.exact("a length")?);
            ext(state, src, w, at, u64::from(len))?;
        }
        0xc8 => {
            let len = u16::from_be_bytes(src.exact("a length")?);
            ext(state, src, w, at, u64::from(len))?;
        }
        0xc9 => {
            let len = u32::from_be_bytes(src.exact("a length")?);
            ext(state, src, w, at, u64::from(len))?;
        }
        0xca => w.f32(f32::from_be_bytes(src.exact("a float")?)),
        0xcb => w.f64(f64::from_be_bytes(src.exact("a float")?)),
        0xcc => w.int(u8::from_be_bytes(src.exact("an integer")?)),
        0xcd => w.int(u16::from_be_bytes(src.exact("an integer")?)),
        0xce => w.int(u32::from_be_bytes(src.exact("an integer")?)),
        0xcf => w.int(u64::from_be_bytes(src.exact("an integer")?)),
        0xd0 => w.int(i8::from_be_bytes(src.exact("an integer")?)),
        0xd1 => w.int(i16::from_be_bytes(src.exact("an integer")?)),
        0xd2 => w.int(i32::from_be_bytes(src.exact("an integer")?)),
        0xd3 => w.int(i64::from_be_bytes(src.exact("an integer")?)),
        0xd4..=0xd8 => ext(state, src, w, at, 1 << (b - 0xd4))?,
        0xd9 => text_of(
            state,
            w,
            u64::from(u8::from_be_bytes(src.exact("a length")?)),
        ),
        0xda => text_of(
            state,
            w,
            u64::from(u16::from_be_bytes(src.exact("a length")?)),
        ),
        0xdb => text_of(
            state,
            w,
            u64::from(u32::from_be_bytes(src.exact("a length")?)),
        ),
        0xdc => {
            let len = u16::from_be_bytes(src.exact("a length")?);
            open(w, src, false, u64::from(len))?;
        }
        0xdd => {
            let len = u32::from_be_bytes(src.exact("a length")?);
            open(w, src, false, u64::from(len))?;
        }
        0xde => {
            let len = u16::from_be_bytes(src.exact("a length")?);
            open(w, src, true, u64::from(len))?;
        }
        0xdf => {
            let len = u32::from_be_bytes(src.exact("a length")?);
            open(w, src, true, u64::from(len))?;
        }
        0xe0..=0xff => w.int(i8::from_be_bytes([b])),
    }
    Ok(true)
}

/// Open a text string of `len` bytes, its bytes copied by the steps that follow.
fn text_of(state: &mut Values, w: &mut Writer, len: u64) {
    w.open_string();
    *state = Values::Text(len);
    if len == 0 {
        // Closed by the step that called: nothing to read.
        let _ = w.close_string();
        *state = Values::Header;
    }
}

/// Open binary data of `len` bytes, written as hex by the steps that follow.
fn bytes_of(state: &mut Values, w: &mut Writer, len: u64) {
    w.open_string();
    *state = Values::Bytes(len);
    if len == 0 {
        let _ = w.close_string();
        *state = Values::Header;
    }
}

/// An extension value of `len` data bytes, its type next: a timestamp (type -1) as its RFC 3339
/// text, any other type as `{"type": …, "data": "<hex>"}` with the data copied by the next steps.
fn ext(
    state: &mut Values,
    src: &mut Source<'_>,
    w: &mut Writer,
    at: u64,
    len: u64,
) -> std::io::Result<()> {
    let [kind] = src.exact::<1>("an extension's type")?;
    let kind = i8::from_be_bytes([kind]);
    if kind == -1 {
        let (secs, nanos) = match len {
            4 => (i64::from(u32::from_be_bytes(src.exact("a timestamp")?)), 0),
            8 => {
                let packed = u64::from_be_bytes(src.exact("a timestamp")?);
                ((packed & 0x3_ffff_ffff) as i64, (packed >> 34) as u32)
            }
            12 => {
                let nanos = u32::from_be_bytes(src.exact("a timestamp")?);
                (i64::from_be_bytes(src.exact("a timestamp")?), nanos)
            }
            _ => {
                return Err(
                    src.invalid_at(at, &format!("a timestamp is {len} bytes, not 4, 8 or 12"))
                )
            }
        };
        if nanos > 999_999_999 {
            return Err(src.invalid_at(at, "a timestamp has more than a second of nanoseconds"));
        }
        w.instant(i128::from(secs), nanos);
        return Ok(());
    }
    if w.at_key() {
        return Err(src.unreadable_at(
            at,
            &format!(
                "a map key is an extension value (type {kind}), which a column name cannot be"
            ),
        ));
    }
    w.open(true, Some(2)).map_err(|r| src.refused(at, r))?;
    w.string("type");
    w.int(kind);
    w.string("data");
    bytes_of(state, w, len);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;
    use crate::error::EngineError;

    /// `bytes` as the JSON text they transcode to, or the error the read ends with.
    fn json(bytes: &[u8]) -> Result<String, EngineError> {
        let verdict = Verdict::default();
        let mut out = String::new();
        text(Box::new(bytes), &verdict)
            .read_to_string(&mut out)
            .map_err(|e| verdict.or(e.into()))?;
        Ok(out)
    }

    #[test]
    fn values_are_written_as_json_lines() {
        // {"a": 1, "b": [true, null, "x"]} then -1 then 2.5
        let bytes = [
            0x82, 0xa1, b'a', 0x01, 0xa1, b'b', 0x93, 0xc3, 0xc0, 0xa1, b'x', 0xff, 0xcb, 0x40,
            0x04, 0, 0, 0, 0, 0, 0,
        ];
        assert_eq!(
            json(&bytes).unwrap(),
            "{\"a\":1,\"b\":[true,null,\"x\"]}\n-1\n2.5\n"
        );
    }

    #[test]
    fn every_integer_width_reads_as_its_value() {
        let cases: [(&[u8], &str); 9] = [
            (&[0x7f], "127"),
            (&[0xe0], "-32"),
            (&[0xcc, 0xff], "255"),
            (&[0xcd, 0xff, 0xff], "65535"),
            (&[0xce, 0xff, 0xff, 0xff, 0xff], "4294967295"),
            (
                &[0xcf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
                "18446744073709551615",
            ),
            (&[0xd0, 0x80], "-128"),
            (&[0xd1, 0x80, 0x00], "-32768"),
            (&[0xd3, 0x80, 0, 0, 0, 0, 0, 0, 0], "-9223372036854775808"),
        ];
        for (bytes, want) in cases {
            assert_eq!(json(bytes).unwrap(), format!("{want}\n"), "{bytes:02x?}");
        }
    }

    #[test]
    fn floats_are_their_shortest_text_and_not_finite_is_null() {
        let f32s = |x: f32| [&[0xca][..], &x.to_be_bytes()].concat();
        let f64s = |x: f64| [&[0xcb][..], &x.to_be_bytes()].concat();
        assert_eq!(json(&f32s(0.1)).unwrap(), "0.1\n");
        assert_eq!(json(&f64s(1e300)).unwrap(), "1e+300\n");
        assert_eq!(json(&f64s(f64::NAN)).unwrap(), "null\n");
        assert_eq!(json(&f32s(f32::NEG_INFINITY)).unwrap(), "null\n");
    }

    #[test]
    fn binary_is_hex_and_an_extension_names_its_type() {
        assert_eq!(json(&[0xc4, 2, 0xde, 0xad]).unwrap(), "\"dead\"\n");
        assert_eq!(json(&[0xc4, 0]).unwrap(), "\"\"\n");
        assert_eq!(
            json(&[0xd5, 5, 0x01, 0x02]).unwrap(),
            "{\"type\":5,\"data\":\"0102\"}\n"
        );
    }

    #[test]
    fn timestamps_are_rfc_3339_in_utc() {
        let ts32 = [0xd6, 0xff, 0x65, 0x92, 0x00, 0x80];
        assert_eq!(json(&ts32).unwrap(), "\"2024-01-01T00:00:00Z\"\n");
        // 64-bit: 500,000,000 ns at second 0.
        let packed: u64 = 500_000_000 << 34;
        let ts64 = [&[0xd7, 0xff][..], &packed.to_be_bytes()].concat();
        assert_eq!(json(&ts64).unwrap(), "\"1970-01-01T00:00:00.5Z\"\n");
        // 96-bit: a second before the epoch.
        let ts96 = [
            &[0xc7, 12, 0xff][..],
            &0u32.to_be_bytes(),
            &(-1i64).to_be_bytes(),
        ]
        .concat();
        assert_eq!(json(&ts96).unwrap(), "\"1969-12-31T23:59:59Z\"\n");
        // Past the year 9999, which RFC 3339 cannot write: its seconds.
        let far = [
            &[0xc7, 12, 0xff][..],
            &0u32.to_be_bytes(),
            &i64::MAX.to_be_bytes(),
        ]
        .concat();
        assert_eq!(json(&far).unwrap(), "9223372036854775807\n");
    }

    #[test]
    fn a_key_that_is_not_a_string_is_its_json_text() {
        // {1: "a", true: "b", nil: "c", 0.5: "d"}
        let bytes = [
            0x84, 0x01, 0xa1, b'a', 0xc3, 0xa1, b'b', 0xc0, 0xa1, b'c', 0xcb, 0x3f, 0xe0, 0, 0, 0,
            0, 0, 0, 0xa1, b'd',
        ];
        assert_eq!(
            json(&bytes).unwrap(),
            "{\"1\":\"a\",\"true\":\"b\",\"null\":\"c\",\"0.5\":\"d\"}\n"
        );
        let err = json(&[0x81, 0x90, 0x01]).unwrap_err().to_string();
        assert!(err.contains("a map key is an array"), "{err}");
    }

    /// A MessagePack map of these `str8` keys, each holding 0.
    fn map_of(keys: impl ExactSizeIterator<Item = String>) -> Vec<u8> {
        let mut bytes = vec![0xdf];
        bytes.extend_from_slice(&(keys.len() as u32).to_be_bytes());
        for key in keys {
            bytes.extend_from_slice(&[0xd9, key.len() as u8]);
            bytes.extend_from_slice(key.as_bytes());
            bytes.push(0x00);
        }
        bytes
    }

    #[test]
    fn keys_that_are_the_same_column_are_refused_naming_it() {
        // {1: "a", "1": "b"}
        let err = json(&[0x82, 0x01, 0xa1, b'a', 0xa1, b'1', 0xa1, b'b']).unwrap_err();
        assert!(matches!(err, EngineError::Query(_)), "{err:?}");
        assert_eq!(
            err.to_string(),
            "query error: cannot read this MessagePack as rows: a map has two keys that are the \
             same column name, `1` (at byte 4)"
        );
        // {true: 1, "true": 2} and {nil: 1, "null": 2}: the second at byte 2 each time.
        for bytes in [
            [&[0x82, 0xc3, 0x01, 0xa4][..], b"true", &[0x02]].concat(),
            [&[0x82, 0xc0, 0x01, 0xa4][..], b"null", &[0x02]].concat(),
        ] {
            let err = json(&bytes).unwrap_err().to_string();
            assert!(err.contains("same column name"), "{err}");
            assert!(err.ends_with("(at byte 3)"), "{err}");
        }
        // A long key, once whole and once a byte at a time, is named by its start.
        let key = format!("é😀{}", "k".repeat(200));
        let bytes = map_of([key.clone(), key.clone()].into_iter());
        let verdict = Verdict::default();
        let trickle = std::io::BufReader::with_capacity(1, &bytes[..]);
        let read = text(Box::new(trickle), &verdict).read_to_string(&mut String::new());
        let err = verdict.or(read.unwrap_err().into()).to_string();
        let start: String = key.chars().take(96).collect(); // its first 100 bytes
        assert!(err.contains(&format!("`{start}…`")), "{err}");
        assert!(
            err.ends_with(&format!("(at byte {})", 5 + 2 + key.len() + 1)),
            "{err}"
        );
        // The same key in maps side by side, or one inside the other, is no repeat.
        // [{"a": 1}, {"a": {"a": 1}}]
        let apart = [
            0x92, 0x81, 0xa1, b'a', 0x01, 0x81, 0xa1, b'a', 0x81, 0xa1, b'a', 0x01,
        ];
        assert_eq!(json(&apart).unwrap(), "[{\"a\":1},{\"a\":{\"a\":1}}]\n");
    }

    #[test]
    fn the_maps_open_hold_at_most_so_many_keys() {
        let keys = |n: usize, prefix: char| (0..n).map(move |i| format!("{prefix}{i}"));
        let most = map_of(keys(100_000, 'k'));
        assert!(json(&most).is_ok());
        let wide = map_of(keys(100_001, 'k'));
        let err = json(&wide).unwrap_err();
        assert!(matches!(err, EngineError::TooLarge(_)), "{err:?}");
        let last = 5 + 100_000 * 2 + keys(100_000, 'k').map(|k| k.len() + 1).sum::<usize>();
        assert_eq!(
            err.to_string(),
            format!(
                "too large: this MessagePack has more than 100000 keys in a map and the maps \
                 around it, the most Lakeleto reads at once (at byte {last})"
            )
        );
        // Two maps of 60,000 keys side by side are read; one inside the other is not.
        let half = map_of(keys(60_000, 'k'));
        let side_by_side = [&[0x92][..], &half, &half].concat();
        assert!(json(&side_by_side).is_ok());
        let mut nested = map_of(keys(60_000, 'o'));
        nested.pop();
        nested.extend_from_slice(&half);
        assert!(matches!(json(&nested), Err(EngineError::TooLarge(_))));
    }

    #[test]
    fn a_string_split_anywhere_reads_whole() {
        let s = "é😀 \"quoted\"\n";
        let bytes = [&[0xa0 | s.len() as u8][..], s.as_bytes()].concat();
        // One byte at a time: every character straddles a chunk.
        let verdict = Verdict::default();
        let mut out = String::new();
        let trickle = std::io::BufReader::with_capacity(1, &bytes[..]);
        text(Box::new(trickle), &verdict)
            .read_to_string(&mut out)
            .unwrap();
        assert_eq!(serde_json::from_str::<String>(out.trim()).unwrap(), s);
    }

    #[test]
    fn what_is_not_messagepack_is_named_and_placed() {
        let cases: [(&[u8], &str); 6] = [
            (&[0xc1], "byte 0xc1 is not a MessagePack value (at byte 0)"),
            (
                &[0x92, 0x01],
                "the input ends inside an array or a map (at byte 2)",
            ),
            (&[0xa3, b'a'], "the input ends inside a string (at byte 2)"),
            (
                &[0xcd, 0x01],
                "the input ends inside an integer (at byte 2)",
            ),
            (
                &[0xa2, 0xff, 0xfe],
                "a string is not valid UTF-8 (at byte 1)",
            ),
            (
                &[0xa1, 0xc3],
                "a string ends partway through a UTF-8 character (at byte 2)",
            ),
        ];
        for (bytes, want) in cases {
            let err = json(bytes).unwrap_err();
            assert!(matches!(err, EngineError::Query(_)), "{err:?}");
            assert_eq!(
                err.to_string(),
                format!("query error: invalid MessagePack: {want}")
            );
        }
    }

    #[test]
    fn a_claimed_length_costs_only_what_is_there() {
        // A string, an array and a map that each claim 4 GiB, in a few bytes.
        for bytes in [
            &[0xdb, 0xff, 0xff, 0xff, 0xff, b'a'][..],
            &[0xdd, 0xff, 0xff, 0xff, 0xff, 0x01][..],
            &[0xdf, 0xff, 0xff, 0xff, 0xff, 0x01][..],
        ] {
            assert!(json(bytes).is_err());
        }
    }

    #[test]
    fn nesting_past_the_limit_is_refused_without_recursion() {
        let deep = vec![0x91; 1_000_000];
        let err = json(&deep).unwrap_err().to_string();
        assert!(err.contains("values nest more than 120 deep"), "{err}");
        let fits = [vec![0x91; 119], vec![0x01]].concat();
        assert_eq!(json(&fits).unwrap().trim().matches('[').count(), 119);
    }

    #[test]
    fn every_prefix_and_every_flipped_byte_is_text_or_a_named_error() {
        let mut fixture = Vec::new();
        // [{"id": 1, "name": "ä", "tags": ["x", "y"], "at": ts32, "raw": bin, "f": 1.5}] x 2
        let record: &[u8] = &[
            0x86, 0xa2, b'i', b'd', 0x01, 0xa4, b'n', b'a', b'm', b'e', 0xa2, 0xc3, 0xa4, 0xa4,
            b't', b'a', b'g', b's', 0x92, 0xa1, b'x', 0xa1, b'y', 0xa2, b'a', b't', 0xd6, 0xff, 0,
            0, 0, 1, 0xa3, b'r', b'a', b'w', 0xc4, 1, 0x7f, 0xa1, b'f', 0xca, 0x3f, 0xc0, 0, 0,
        ];
        fixture.push(0x92);
        fixture.extend_from_slice(record);
        fixture.extend_from_slice(record);
        assert!(json(&fixture).is_ok());
        for end in 0..fixture.len() {
            let _ = json(&fixture[..end]);
        }
        for i in 0..fixture.len() {
            for bit in 0..8 {
                let mut flipped = fixture.clone();
                flipped[i] ^= 1 << bit;
                match json(&flipped) {
                    Ok(text) => {
                        for line in text.lines() {
                            serde_json::from_str::<serde_json::Value>(line)
                                .unwrap_or_else(|e| panic!("byte {i} bit {bit}: {e}: {line}"));
                        }
                    }
                    Err(e) => assert!(
                        e.to_string().contains("MessagePack"),
                        "byte {i} bit {bit}: {e}"
                    ),
                }
            }
        }
    }
}
