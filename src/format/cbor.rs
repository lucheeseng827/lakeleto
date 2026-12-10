//! CBOR (RFC 8949, `.cbor`) as JSON text, for the JSON reader ([`super::transcode`]).
//!
//! A file is one item or a CBOR sequence (RFC 8742), items back to back. Each top-level item
//! becomes one line of JSON:
//!
//! - integers, text, `true`, `false` and `null` as themselves, and `undefined` as `null`;
//! - a float as its shortest text — a half or single-precision float as the shortest text of that
//!   width — and NaN or an infinity as `null`, which JSON has in their place;
//! - a byte string as lower-case hex;
//! - a string or a container of indefinite length as the whole it is;
//! - a simple value with no meaning of its own as `{"simple": <n>}`.
//!
//! Tags: an epoch time (tag 1) is an RFC 3339 string in UTC, or its seconds if it falls outside
//! the years 0000 to 9999; a bignum (tags 2 and 3) is its integer, exact up to 128 bits and the
//! nearest float past that, as JSON text of the same number reads. Every other tag — the
//! self-describe tag (55799), a date string (0), a URI (32) and any Lakeleto does not know — is
//! read as the item it tags.
//!
//! A map key that is not text is written as its JSON text, quoted, as MessagePack's is. A map with
//! two keys of one column name, a key written twice or `1` and `"1"` (or `h'00ff'` and `"00ff"`),
//! is refused, naming it. A key that is an array, a map or a simple value has no column name and
//! is refused.
//!
//! It is read a step at a time, nothing held but the containers open around the next item. A
//! length is never allocated for: a string is copied as its bytes arrive.

use std::io::BufRead;

use super::transcode::{Kind, Pump, Refusal, Source, Steps, Verdict, Writer};

/// `raw`, CBOR, as JSON text.
pub(crate) fn text<'a>(
    raw: Box<dyn BufRead + Send + 'a>,
    verdict: &'a Verdict,
) -> Box<dyn BufRead + Send + 'a> {
    Box::new(Pump::new(
        Source::new(raw, verdict, Kind::Cbor),
        Items::default(),
    ))
}

/// A tag whose meaning Lakeleto writes, read before the item it tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tag {
    /// 1: seconds since the epoch.
    Epoch,
    /// 2 and 3: an unsigned or a negative bignum, its magnitude in a byte string.
    Big { neg: bool },
    /// Any other: its item is read as it is, but an item must still follow it.
    Other,
}

/// Where a string's bytes go.
#[derive(Debug, Clone, Copy)]
enum Sink {
    /// Text, as a JSON string.
    Text,
    /// Bytes, as a JSON string of hex.
    Hex,
    /// A bignum's magnitude, written as its number once it is whole.
    Big(Big),
}

/// A bignum read so far: exact while it fits 128 bits, and as a float throughout.
#[derive(Debug, Clone, Copy, Default)]
struct Big {
    neg: bool,
    exact: u128,
    approx: f64,
    wide: bool,
}

impl Big {
    fn feed(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if !self.wide {
                if self.exact >> 120 != 0 {
                    self.wide = true;
                } else {
                    self.exact = self.exact << 8 | u128::from(b);
                }
            }
            self.approx = self.approx * 256.0 + f64::from(b);
        }
    }

    /// The bignum's value: `n` for tag 2, `-1 - n` for tag 3.
    fn write(self, w: &mut Writer) {
        match (self.wide, self.neg) {
            (false, false) => w.int(self.exact),
            (false, true) => match self.exact.checked_add(1) {
                Some(n) => w.scalar(format!("-{n}").as_bytes()),
                None => w.scalar(b"-340282366920938463463374607431768211456"),
            },
            (true, false) => w.f64(self.approx),
            (true, true) => w.f64(-1.0 - self.approx),
        }
    }
}

/// Where the reading is.
#[derive(Debug, Default, Clone, Copy)]
enum At {
    /// At the next item's initial byte.
    #[default]
    Header,
    /// Partway through a string's bytes, this many left; `chunked` if they are one chunk of a
    /// string of indefinite length.
    Bytes {
        left: u64,
        sink: Sink,
        chunked: bool,
    },
    /// Inside a string of indefinite length, at its next chunk or the break that ends it.
    Chunk { sink: Sink },
}

#[derive(Debug, Default)]
struct Items {
    at: At,
    /// A tag read, whose item is next.
    tag: Option<Tag>,
}

impl Steps for Items {
    fn step(&mut self, src: &mut Source<'_>, w: &mut Writer) -> std::io::Result<bool> {
        match self.at {
            At::Header => return self.header(src, w),
            At::Bytes {
                left,
                mut sink,
                chunked,
            } => {
                let at = src.pos;
                let data = src.peek(left)?;
                if data.is_empty() {
                    return Err(src.invalid_at(at, "the input ends inside a string"));
                }
                let n = data.len();
                let fed = match &mut sink {
                    Sink::Text => w.utf8(data),
                    Sink::Hex => {
                        w.hex(data);
                        Ok(())
                    }
                    Sink::Big(big) => {
                        big.feed(data);
                        Ok(())
                    }
                };
                src.advance(n);
                fed.map_err(|r| src.refused(at, r))?;
                let left = left - n as u64;
                self.at = if left > 0 {
                    At::Bytes {
                        left,
                        sink,
                        chunked,
                    }
                } else if chunked {
                    // Each chunk of text is UTF-8 whole: a character is never cut between two.
                    if matches!(sink, Sink::Text) && w.mid_character() {
                        return Err(src.refused(at, Refusal::CutCharacter));
                    }
                    At::Chunk { sink }
                } else {
                    self.finish(sink, src, w)?;
                    At::Header
                };
            }
            At::Chunk { sink } => {
                let at = src.pos;
                let Some(b) = src.byte()? else {
                    return Err(src.invalid_at(at, "the input ends inside a string"));
                };
                if b == 0xff {
                    self.finish(sink, src, w)?;
                    self.at = At::Header;
                    return Ok(true);
                }
                let major = if matches!(sink, Sink::Text) { 3 } else { 2 };
                if b >> 5 != major || b & 0x1f == 31 {
                    return Err(src.invalid_at(
                        at,
                        "a string of indefinite length holds something other than a string of \
                         its kind",
                    ));
                }
                let len = argument(b & 0x1f, src, at)?;
                if len > 0 {
                    self.at = At::Bytes {
                        left: len,
                        sink,
                        chunked: true,
                    };
                }
            }
        }
        Ok(true)
    }
}

impl Items {
    /// Read the next item's initial byte and write what it settles: a scalar whole, the opening
    /// of a container or a string, a break, or a tag to hold for the item after it.
    fn header(&mut self, src: &mut Source<'_>, w: &mut Writer) -> std::io::Result<bool> {
        let at = src.pos;
        let Some(b) = src.byte()? else {
            if self.tag.is_some() {
                return Err(src.invalid_at(at, "the input ends after a tag, before its item"));
            }
            if w.at_top() {
                return Ok(false);
            }
            return Err(src.invalid_at(at, "the input ends inside an array or a map"));
        };
        let (major, info) = (b >> 5, b & 0x1f);
        let tag = self.tag.take();
        if b == 0xff {
            if tag.is_some() {
                return Err(src.invalid_at(at, "a break where a tag's item should be"));
            }
            w.close().map_err(|r| src.refused(at, r))?;
            return Ok(true);
        }
        if (28..=30).contains(&info) {
            return Err(src.invalid_at(at, &format!("additional information {info} is reserved")));
        }
        if major == 7 {
            return simple(tag, info, src, w, at).map(|()| true);
        }
        if info == 31 {
            match major {
                2 => self.string(bytes_sink(tag), None, src, w)?,
                3 => self.string(Sink::Text, None, src, w)?,
                4 => open(w, src, at, false, None)?,
                5 => open(w, src, at, true, None)?,
                _ => {
                    return Err(src.invalid_at(
                        at,
                        &format!("an item of major type {major} has an indefinite length"),
                    ))
                }
            }
            return Ok(true);
        }
        let arg = argument(info, src, at)?;
        match major {
            0 if tag == Some(Tag::Epoch) => w.instant(i128::from(arg), 0),
            0 => w.int(arg),
            1 if tag == Some(Tag::Epoch) => w.instant(-1 - i128::from(arg), 0),
            1 => w.int(-1 - i128::from(arg)),
            2 => self.string(bytes_sink(tag), Some(arg), src, w)?,
            3 => self.string(Sink::Text, Some(arg), src, w)?,
            4 => open(w, src, at, false, Some(arg))?,
            5 => open(w, src, at, true, Some(arg))?,
            _ => {
                self.tag = match arg {
                    1 => Some(Tag::Epoch),
                    2 => Some(Tag::Big { neg: false }),
                    3 => Some(Tag::Big { neg: true }),
                    _ => Some(Tag::Other),
                }
            }
        }
        Ok(true)
    }

    /// Open a string of `len` bytes, or of indefinite length, its bytes read by the steps that
    /// follow.
    fn string(
        &mut self,
        sink: Sink,
        len: Option<u64>,
        src: &Source<'_>,
        w: &mut Writer,
    ) -> std::io::Result<()> {
        if !matches!(sink, Sink::Big(_)) {
            w.open_string();
        }
        self.at = match len {
            None => At::Chunk { sink },
            Some(0) => {
                self.finish(sink, src, w)?;
                At::Header
            }
            Some(left) => At::Bytes {
                left,
                sink,
                chunked: false,
            },
        };
        Ok(())
    }

    /// The string whose bytes have all been read, written whole.
    fn finish(&mut self, sink: Sink, src: &Source<'_>, w: &mut Writer) -> std::io::Result<()> {
        match sink {
            Sink::Text | Sink::Hex => w.close_string().map_err(|r| src.refused(src.pos, r)),
            Sink::Big(big) => {
                big.write(w);
                Ok(())
            }
        }
    }
}

/// Open an array or a map, refused where the writer will not open one.
fn open(
    w: &mut Writer,
    src: &Source<'_>,
    at: u64,
    map: bool,
    len: Option<u64>,
) -> std::io::Result<()> {
    w.open(map, len).map_err(|r| src.refused(at, r))
}

/// Where a byte string's bytes go: a bignum's magnitude after tag 2 or 3, hex otherwise.
fn bytes_sink(tag: Option<Tag>) -> Sink {
    match tag {
        Some(Tag::Big { neg }) => Sink::Big(Big {
            neg,
            ..Big::default()
        }),
        _ => Sink::Hex,
    }
}

/// An initial byte's argument: in the byte itself below 24, else in the 1, 2, 4 or 8 that follow.
fn argument(info: u8, src: &mut Source<'_>, at: u64) -> std::io::Result<u64> {
    Ok(match info {
        0..=23 => u64::from(info),
        24 => u64::from(u8::from_be_bytes(src.exact("an argument")?)),
        25 => u64::from(u16::from_be_bytes(src.exact("an argument")?)),
        26 => u64::from(u32::from_be_bytes(src.exact("an argument")?)),
        27 => u64::from_be_bytes(src.exact("an argument")?),
        _ => return Err(src.invalid_at(at, &format!("additional information {info} is reserved"))),
    })
}

/// Major type 7: `false`, `true`, `null`, `undefined`, a float, or a simple value.
fn simple(
    tag: Option<Tag>,
    info: u8,
    src: &mut Source<'_>,
    w: &mut Writer,
    at: u64,
) -> std::io::Result<()> {
    let epoch = tag == Some(Tag::Epoch);
    match info {
        20 => w.scalar(b"false"),
        21 => w.scalar(b"true"),
        22 | 23 => w.scalar(b"null"),
        25 => {
            let x = half(u16::from_be_bytes(src.exact("a float")?));
            if !(epoch && instant(w, f64::from(x))) {
                w.f32(x);
            }
        }
        26 => {
            let x = f32::from_be_bytes(src.exact("a float")?);
            if !(epoch && instant(w, f64::from(x))) {
                w.f32(x);
            }
        }
        27 => {
            let x = f64::from_be_bytes(src.exact("a float")?);
            if !(epoch && instant(w, x)) {
                w.f64(x);
            }
        }
        24 => {
            let [n] = src.exact::<1>("a simple value")?;
            if n < 32 {
                return Err(src.invalid_at(at, "a simple value under 32 is written in two bytes"));
            }
            simple_value(n, src, w, at)?;
        }
        _ => simple_value(info, src, w, at)?,
    }
    Ok(())
}

/// A simple value with no meaning of its own, as `{"simple": n}`.
fn simple_value(n: u8, src: &Source<'_>, w: &mut Writer, at: u64) -> std::io::Result<()> {
    if w.at_key() {
        return Err(src.unreadable_at(
            at,
            &format!("a map key is a simple value ({n}), which a column name cannot be"),
        ));
    }
    w.open(true, Some(1)).map_err(|r| src.refused(at, r))?;
    w.string("simple");
    w.int(n);
    Ok(())
}

/// Seconds since the epoch, as a float, written as the instant they are. `false` (nothing
/// written) when they are not finite.
fn instant(w: &mut Writer, x: f64) -> bool {
    // Past ±1e15 seconds a float has no fraction to keep, and no year RFC 3339 writes.
    if !x.is_finite() || x.abs() >= 1e15 {
        return false;
    }
    let whole = x.floor();
    let mut secs = whole as i128;
    let mut nanos = ((x - whole) * 1e9).round() as u32;
    if nanos >= 1_000_000_000 {
        secs += 1;
        nanos = 0;
    }
    w.instant(secs, nanos);
    true
}

/// A half-precision float (IEEE 754 binary16), as the `f32` it is.
fn half(bits: u16) -> f32 {
    let exp = i32::from((bits >> 10) & 0x1f);
    let mant = f32::from(bits & 0x3ff);
    let magnitude = match exp {
        0 => mant * 2f32.powi(-24),
        31 if mant == 0.0 => f32::INFINITY,
        31 => f32::NAN,
        _ => (mant + 1024.0) * 2f32.powi(exp - 25),
    };
    if bits & 0x8000 == 0 {
        magnitude
    } else {
        -magnitude
    }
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

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    /// A tag this reader does not know still needs its item, and a chunk of text never ends
    /// partway through a character.
    #[test]
    fn an_unknown_tag_needs_its_item_and_each_chunk_of_text_is_whole() {
        // 55799, self-described CBOR, then 1.
        assert_eq!(json(&hex("d9d9f701")).unwrap().trim(), "1");
        let err = |h: &str| json(&hex(h)).unwrap_err().to_string();
        assert!(
            err("d9d9f7").contains("ends after a tag"),
            "{}",
            err("d9d9f7")
        );
        // An array of indefinite length: tag 99, then its break.
        let e = err("9fd863ff");
        assert!(e.contains("a break where a tag's item should be"), "{e}");
        // `é` (c3 a9) cut between two chunks of a text of indefinite length.
        let e = err("7f61c361a9ff");
        assert!(e.contains("partway through a UTF-8 character"), "{e}");
        assert_eq!(json(&hex("7f62c3a96161ff")).unwrap().trim(), "\"éa\"");
    }

    /// RFC 8949's own examples (Appendix A), each as the JSON it reads as.
    #[test]
    fn the_rfc_examples_read_as_their_json() {
        let cases = [
            ("00", "0"),
            ("17", "23"),
            ("1818", "24"),
            ("1903e8", "1000"),
            ("1a000f4240", "1000000"),
            ("1bffffffffffffffff", "18446744073709551615"),
            ("c249010000000000000000", "18446744073709551616"),
            ("3bffffffffffffffff", "-18446744073709551616"),
            ("c349010000000000000000", "-18446744073709551617"),
            ("20", "-1"),
            ("3903e7", "-1000"),
            ("f90000", "0.0"),
            ("f98000", "-0.0"),
            ("f93c00", "1.0"),
            ("fb3ff199999999999a", "1.1"),
            ("f93e00", "1.5"),
            ("f97bff", "65504.0"),
            ("fa47c35000", "100000.0"),
            ("fb7e37e43c8800759c", "1e+300"),
            ("f9c400", "-4.0"),
            ("fbc010666666666666", "-4.1"),
            ("f97c00", "null"),
            ("f97e00", "null"),
            ("fa7f800000", "null"),
            ("fbfff0000000000000", "null"),
            ("f4", "false"),
            ("f5", "true"),
            ("f6", "null"),
            ("f7", "null"),
            ("f0", "{\"simple\":16}"),
            ("f8ff", "{\"simple\":255}"),
            (
                "c074323031332d30332d32315432303a30343a30305a",
                "\"2013-03-21T20:04:00Z\"",
            ),
            ("c11a514b67b0", "\"2013-03-21T20:04:00Z\""),
            ("c1fb41d452d9ec200000", "\"2013-03-21T20:04:00.5Z\""),
            ("d74401020304", "\"01020304\""),
            ("d818456449455446", "\"6449455446\""),
            (
                "d82076687474703a2f2f7777772e6578616d706c652e636f6d",
                "\"http://www.example.com\"",
            ),
            ("40", "\"\""),
            ("4401020304", "\"01020304\""),
            ("60", "\"\""),
            ("6161", "\"a\""),
            ("6449455446", "\"IETF\""),
            ("62225c", "\"\\\"\\\\\""),
            ("62c3bc", "\"ü\""),
            ("63e6b0b4", "\"水\""),
            ("64f0908591", "\"𐅑\""),
            ("80", "[]"),
            ("83010203", "[1,2,3]"),
            ("8301820203820405", "[1,[2,3],[4,5]]"),
            ("a0", "{}"),
            ("a201020304", "{\"1\":2,\"3\":4}"),
            ("a26161016162820203", "{\"a\":1,\"b\":[2,3]}"),
            ("826161a161626163", "[\"a\",{\"b\":\"c\"}]"),
            ("5f42010243030405ff", "\"0102030405\""),
            ("7f657374726561646d696e67ff", "\"streaming\""),
            ("9fff", "[]"),
            ("9f018202039f0405ffff", "[1,[2,3],[4,5]]"),
            ("9f01820203820405ff", "[1,[2,3],[4,5]]"),
            ("83018202039f0405ff", "[1,[2,3],[4,5]]"),
            ("83019f0203ff820405", "[1,[2,3],[4,5]]"),
            ("bf61610161629f0203ffff", "{\"a\":1,\"b\":[2,3]}"),
            ("826161bf61626163ff", "[\"a\",{\"b\":\"c\"}]"),
            ("bf6346756ef563416d7421ff", "{\"Fun\":true,\"Amt\":-2}"),
        ];
        for (bytes, want) in cases {
            assert_eq!(json(&hex(bytes)).unwrap(), format!("{want}\n"), "{bytes}");
        }
        // Twenty-five items, by a one-byte length and by a break.
        let counted = [
            &hex("9819")[..],
            &(1u8..=23).collect::<Vec<_>>(),
            &hex("18181819"),
        ]
        .concat();
        let broken = [
            &hex("9f")[..],
            &(1u8..=23).collect::<Vec<_>>(),
            &hex("18181819ff"),
        ]
        .concat();
        let want = format!(
            "[{}]\n",
            (1..=25)
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        assert_eq!(json(&counted).unwrap(), want);
        assert_eq!(json(&broken).unwrap(), want);
    }

    #[test]
    fn a_sequence_is_one_line_per_item_and_self_description_is_read_past() {
        assert_eq!(
            json(&hex("01a1616102d9d9f78103")).unwrap(),
            "1\n{\"a\":2}\n[3]\n"
        );
    }

    #[test]
    fn bignums_are_exact_to_128_bits_and_the_nearest_float_past_them() {
        let max = [&hex("c350")[..], &[0xff; 16]].concat();
        assert_eq!(
            json(&max).unwrap(),
            "-340282366920938463463374607431768211456\n"
        );
        let u128_max = [&hex("c250")[..], &[0xff; 16]].concat();
        assert_eq!(json(&u128_max).unwrap(), format!("{}\n", u128::MAX));
        // 2^200, as cbor2 writes it: 26 bytes.
        let wide = [&hex("c2581a01")[..], &[0; 25]].concat();
        assert_eq!(json(&wide).unwrap(), "1.6069380442589903e+60\n");
        // Leading zeros are not width; empty is zero; chunks are one magnitude.
        assert_eq!(
            json(&hex("c2510000000000000000000000000000000001")).unwrap(),
            "1\n"
        );
        assert_eq!(json(&hex("c240")).unwrap(), "0\n");
        assert_eq!(json(&hex("c3405f4101420203ff")).unwrap().lines().count(), 2);
        assert_eq!(json(&hex("c25f4101420203ff")).unwrap(), "66051\n");
        // As a key, its text.
        assert_eq!(json(&hex("a1c2420100f5")).unwrap(), "{\"256\":true}\n");
    }

    #[test]
    fn an_epoch_time_past_rfc_3339_is_its_seconds() {
        assert_eq!(
            json(&hex("c11b7fffffffffffffff")).unwrap(),
            "9223372036854775807\n"
        );
        assert_eq!(
            json(&hex("c13bffffffffffffffff")).unwrap(),
            "-18446744073709551616\n"
        );
        assert_eq!(json(&hex("c1fb7ff0000000000000")).unwrap(), "null\n");
        assert_eq!(json(&hex("c120")).unwrap(), "\"1969-12-31T23:59:59Z\"\n");
        // A tag on an item it does not fit is read as the item.
        assert_eq!(json(&hex("c16161")).unwrap(), "\"a\"\n");
        assert_eq!(json(&hex("c2820102")).unwrap(), "[1,2]\n");
    }

    #[test]
    fn keys_that_are_the_same_column_are_refused_naming_it() {
        let cases = [
            // {1: "a", "1": "b"}
            ("a201616161316162", "`1` (at byte 4)"),
            // {"ab": 1, (_ "a" "b"): 2}: a key in chunks is the key it spells.
            ("a2626162017f61616162ff02", "`ab` (at byte 5)"),
            // {1: 0, 2(h'01'): 1}: a bignum is its number, from its tag on.
            ("a20100c2410101", "`1` (at byte 3)"),
            // {h'00ff': 1, "00ff": 2}: bytes are their hex.
            ("a24200ff01643030666602", "`00ff` (at byte 5)"),
            // {_ "a": 1, "a": 2}
            ("bf616101616102ff", "`a` (at byte 4)"),
        ];
        for (input, want) in cases {
            let err = json(&hex(input)).unwrap_err();
            assert!(matches!(err, EngineError::Query(_)), "{input}: {err:?}");
            assert_eq!(
                err.to_string(),
                format!(
                    "query error: cannot read this CBOR as rows: a map has two keys that are the \
                     same column name, {want}"
                ),
                "{input}"
            );
        }
        // Maps of indefinite length side by side let go of their keys as each ends:
        // [_ {_ 60,000 keys}, {_ 60,000 keys}]
        let mut half = vec![0xbf];
        for i in 0..60_000 {
            let key = format!("k{i}");
            half.push(0x60 | key.len() as u8);
            half.extend_from_slice(key.as_bytes());
            half.push(0x00);
        }
        half.push(0xff);
        let side_by_side = [&[0x9f][..], &half, &half, &[0xff]].concat();
        assert!(json(&side_by_side).is_ok());
    }

    #[test]
    fn a_string_split_anywhere_reads_whole() {
        let s = "é😀 \"quoted\"\n";
        let bytes = [&[0x60 | s.len() as u8][..], s.as_bytes()].concat();
        let verdict = Verdict::default();
        let mut out = String::new();
        let trickle = std::io::BufReader::with_capacity(1, &bytes[..]);
        text(Box::new(trickle), &verdict)
            .read_to_string(&mut out)
            .unwrap();
        assert_eq!(serde_json::from_str::<String>(out.trim()).unwrap(), s);
    }

    #[test]
    fn what_is_not_cbor_is_named_and_placed() {
        let cases = [
            ("1c", "additional information 28 is reserved (at byte 0)"),
            (
                "1f",
                "an item of major type 0 has an indefinite length (at byte 0)",
            ),
            (
                "ff",
                "a break outside a container of indefinite length (at byte 0)",
            ),
            (
                "bf6161ff",
                "a map ends between a key and its value (at byte 3)",
            ),
            (
                "8201",
                "the input ends inside an array or a map (at byte 2)",
            ),
            ("6361", "the input ends inside a string (at byte 2)"),
            ("7f6161", "the input ends inside a string (at byte 3)"),
            ("1901", "the input ends inside an argument (at byte 2)"),
            (
                "c1",
                "the input ends after a tag, before its item (at byte 1)",
            ),
            ("c1ff", "a break where a tag's item should be (at byte 1)"),
            (
                "f810",
                "a simple value under 32 is written in two bytes (at byte 0)",
            ),
            (
                "5f6161ff",
                "a string of indefinite length holds something other than a string of its kind \
                 (at byte 1)",
            ),
            ("62fffe", "a string is not valid UTF-8 (at byte 1)"),
            (
                "61c3",
                "a string ends partway through a UTF-8 character (at byte 2)",
            ),
        ];
        for (bytes, want) in cases {
            let err = json(&hex(bytes)).unwrap_err();
            assert!(matches!(err, EngineError::Query(_)), "{bytes}: {err:?}");
            assert_eq!(
                err.to_string(),
                format!("query error: invalid CBOR: {want}"),
                "{bytes}"
            );
        }
        for (bytes, want) in [
            ("a18001", "a map key is an array"),
            ("a1a001", "a map key is a map"),
            ("a1f001", "a map key is a simple value (16)"),
        ] {
            let err = json(&hex(bytes)).unwrap_err().to_string();
            assert!(err.contains(want), "{bytes}: {err}");
        }
    }

    #[test]
    fn a_claimed_length_costs_only_what_is_there() {
        for bytes in [
            "5bffffffffffffffff61",
            "7bffffffffffffffff61",
            "9bffffffffffffffff01",
            "bbffffffffffffffff01",
            "c25bffffffffffffffff01",
        ] {
            assert!(json(&hex(bytes)).is_err(), "{bytes}");
        }
    }

    #[test]
    fn nesting_past_the_limit_is_refused_without_recursion() {
        for byte in [0x81, 0x9f, 0xa1] {
            let deep = vec![byte; 1_000_000];
            let err = json(&deep).unwrap_err().to_string();
            assert!(
                err.contains("nest more than 120 deep") || err.contains("a map key is"),
                "{byte:02x}: {err}"
            );
        }
        let fits = [vec![0x81; 119], vec![0x01]].concat();
        assert_eq!(json(&fits).unwrap().trim().matches('[').count(), 119);
        // A million tags hold nothing open.
        let tags = [vec![0xc1; 1_000_000], vec![0x00]].concat();
        assert_eq!(json(&tags).unwrap(), "\"1970-01-01T00:00:00Z\"\n");
    }

    #[test]
    fn half_floats_are_every_value_they_can_be() {
        for bits in 0..=u16::MAX {
            let x = half(bits);
            let exp = (bits >> 10) & 0x1f;
            if exp == 31 {
                assert!(!x.is_finite(), "{bits:04x}");
                continue;
            }
            // Every finite half is exact in f32, and its bits round-trip through the encoding.
            let back = {
                let b = x.to_bits();
                let sign = ((b >> 16) & 0x8000) as u16;
                if x == 0.0 {
                    sign
                } else {
                    let e = ((b >> 23) & 0xff) as i32 - 127;
                    if e < -14 {
                        sign | (x.abs() * 2f32.powi(24)) as u16
                    } else {
                        sign | (((e + 15) as u16) << 10) | ((b >> 13) & 0x3ff) as u16
                    }
                }
            };
            assert_eq!(back, bits, "{bits:04x} read as {x}");
        }
    }

    #[test]
    fn every_prefix_and_every_flipped_byte_is_text_or_a_named_error() {
        // [{"id": 1, "name": "ä", "tags": (_ "x", "y"), "at": 1(0), "raw": h'7f', "f": 1.5,
        //   "big": 2(h'0100')}] twice, self-described.
        let record = hex(concat!(
            "a7",
            "62696401",
            "646e616d6562c3a4",
            "64746167739f61786179ff",
            "626174c100",
            "63726177417f",
            "6166f93e00",
            "63626967c2420100",
        ));
        let fixture = [&hex("d9d9f782")[..], &record, &record].concat();
        assert!(json(&fixture).is_ok(), "{:?}", json(&fixture));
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
                    Err(e) => assert!(e.to_string().contains("CBOR"), "byte {i} bit {bit}: {e}"),
                }
            }
        }
    }
}
