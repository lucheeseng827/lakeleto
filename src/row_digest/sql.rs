//! The spec as SQL: the expressions a store evaluates to produce a row's digest
//! itself, so nothing but digests crosses the network.
//!
//! A caller builds a row's digest in three steps: [`canonical`] and [`cell`] for
//! each column, [`row_text`] over the cells in the order of the columns' names
//! ([`crate::row_digest::folded`]), then [`row_digest`]. Summing digests needs [`wide_decimal`].

use crate::row_digest::{CompareAs, Dialect, Family};

/// The type a store's text is, for `CAST(… AS …)`.
pub fn text_type(d: Dialect) -> &'static str {
    match d {
        Dialect::Postgres => "TEXT",
        Dialect::BigQuery | Dialect::Databricks => "STRING",
        _ => "VARCHAR",
    }
}

/// A decimal wide enough to sum 60-bit digests over any table.
pub fn wide_decimal(d: Dialect) -> &'static str {
    match d {
        Dialect::Postgres => "NUMERIC(38,0)",
        Dialect::Snowflake => "NUMBER(38,0)",
        Dialect::BigQuery => "BIGNUMERIC",
        _ => "DECIMAL(38,0)",
    }
}

/// A column exactly as the store keeps it, always quoted. Quoting a stored name is
/// the one way to refer to it that no store folds.
///
/// The name must hold no quote of the store's own kind; a caller reading names from
/// `information_schema` refuses such a column before it gets here.
pub fn quoted(d: Dialect, name: &str) -> String {
    match d {
        Dialect::BigQuery | Dialect::Databricks => format!("`{name}`"),
        _ => format!("\"{name}\""),
    }
}

/// What is said of a number that has no text, on a store whose SQL has to say it.
const TOO_WIDE: &str = "a number of more than 38 digits";

/// The doubles that an end of their shortest form is not found for by writing them with 15
/// digits, with 16 and with 17 and taking the first that reads back: 2^89 and 2^122, of those
/// under 10^38 that this could show for. Below a power of two doubles lie half as far apart as
/// above it, so the closest text of 16 digits, which is less than these, is another double's.
/// The next one up is theirs.
const POWERS: [&str; 2] = ["6.189700196426902E26", "5.316911983139664E36"];

/// The digits of the shortest decimal form of the double `f`, a whole number from 2^54 up to
/// 10^38, in the SQL of Databricks.
///
/// Its `format_string` is Java's, and Java 17's writes some doubles that large with a last
/// digit that is not the closest. So the digits are made in whole numbers. The double is a
/// multiple of 4, so what is over a multiple of 2^64 fits a BIGINT once it is divided by 4,
/// and neither division loses a bit. No such double is halfway between two texts.
fn databricks_digits(f: &str) -> String {
    let all = format!(
        "CAST(CAST(CAST(ABS({f}) / 1.8446744073709551616E19 AS BIGINT) AS DECIMAL(38,0)) * 18446744073709551616 + \
         CAST(CAST(ABS({f}) % 1.8446744073709551616E19 / 4 AS BIGINT) AS DECIMAL(38,0)) * 4 AS STRING)"
    );
    // The first so many, rounded, and a 0 for each that is left.
    let first = |n: u32| {
        format!(
            "CONCAT(CAST(CAST(SUBSTR(rd_digits, 1, {n}) AS BIGINT) + CASE WHEN SUBSTR(rd_digits, {}, 1) >= '5' THEN 1 ELSE \
             0 END AS STRING), REPEAT('0', LENGTH(rd_digits) - {n}))",
            n + 1
        )
    };
    let try_first = |n: u32| {
        let text = first(n);
        format!("WHEN CAST({text} AS DOUBLE) = ABS({f}) THEN {text}")
    };
    let powers = POWERS
        .map(|p| format!("WHEN ABS({f}) = {p} THEN '{p}'"))
        .join(" ");
    // A function of one value is how a name is given to it inside an expression. The name hides
    // a table's of the same name, so it is one that no table has.
    format!(
        "TRANSFORM(ARRAY({all}), rd_digits -> CASE {} {} {powers} ELSE {} END)[0]",
        try_first(15),
        try_first(16),
        first(17)
    )
}

/// `v`'s canonical text in this store's SQL. NULL stays NULL; [`cell`] encodes it.
///
/// `v` is an expression for the column, such as `t."amount"`. `family` is the
/// column's own, which BigQuery needs to tell an instant from a wall-clock reading.
pub fn canonical(d: Dialect, v: &str, compare: CompareAs, family: Family) -> String {
    let t = text_type(d);
    match compare {
        CompareAs::Scaled { places, round: _ } => {
            // Cast to a decimal of exactly `places` places (which rounds a value
            // carrying more), then shift the point away.
            let dec = |p: u32| match d {
                Dialect::Snowflake => format!("NUMBER(38, {p})"),
                _ => format!("DECIMAL(38, {p})"),
            };
            let scaled = |v: &str| {
                // BigQuery takes a parameterized type on a column or a script variable
                // only, so `CAST(... AS BIGNUMERIC(38, p))` is refused. Its BIGNUMERIC
                // holds 38 places, and ROUND to `places` takes a 5 away from zero, as a
                // cast to a decimal does elsewhere. The text of a whole BIGNUMERIC is
                // cut at a point if BigQuery writes one. It holds some numbers of 39
                // digits, which every other form refuses, so this one is told to.
                if d == Dialect::BigQuery {
                    let rounded = format!("ROUND(CAST({v} AS BIGNUMERIC), {places})");
                    let whole = match places {
                        0 => rounded,
                        _ => format!("{rounded} * 1{}", "0".repeat(places as usize)),
                    };
                    let text = format!("REGEXP_REPLACE(CAST({whole} AS {t}), r'\\.0*$', '')");
                    // A float is held to the 38 digits before it is a text.
                    return match family {
                        Family::Float => text,
                        _ => format!(
                            "IF(ABS({whole}) >= CAST('1e38' AS BIGNUMERIC), ERROR('{TOO_WIDE}'), {text})"
                        ),
                    };
                }
                // Databricks computes the product of a DECIMAL(38, places) with as many places,
                // six at most, and what they leave of 38 digits before the point. A number of
                // more digits than that, as the integer it is written as, is lost. The
                // point is taken out of the text instead, as on DuckDB. But a session that is
                // not ANSI writes 0.0000001 at 18 places as 1.00000000000E-7, and those are
                // small enough to multiply. In such a session a cast that fails is NULL too,
                // and that is what a missing value digests as. So the casts are TRY_CAST in
                // every session, and what they leave out is an error.
                if d == Dialect::Databricks {
                    let decimal = format!("TRY_CAST({v} AS {})", dec(places));
                    let no_point =
                        format!("CAST(REPLACE(CAST({decimal} AS {t}), '.', '') AS {})", dec(0));
                    let whole = match places {
                        0 => decimal,
                        1..=6 => no_point,
                        _ => format!(
                            "CASE WHEN ABS({decimal}) < 1 THEN CAST({decimal} * 1{} AS {}) ELSE {no_point} END",
                            "0".repeat(places as usize),
                            dec(0)
                        ),
                    };
                    let text = format!("COALESCE(CAST({whole} AS {t}), raise_error('{TOO_WIDE}'))");
                    // A float is held to be a number before it is a text.
                    return match family {
                        Family::Float => text,
                        _ => format!("CASE WHEN {v} IS NOT NULL THEN {text} END"),
                    };
                }
                if places == 0 {
                    return format!("CAST(CAST({v} AS {}) AS {t})", dec(0));
                }
                // DuckDB types the product before it computes it, as DECIMAL(38, places)
                // times an integer, and refuses it as an overflow once the value and
                // 10^places together pass 38 digits: 100 at 18 places. So the point is
                // taken out of the decimal's text instead, and the HUGEINT it then reads
                // as drops the leading zeros and a zero's sign.
                if d == Dialect::DuckDb {
                    return format!(
                        "CAST(CAST(REPLACE(CAST(CAST({v} AS {}) AS {t}), '.', '') AS HUGEINT) AS {t})",
                        dec(places)
                    );
                }
                let pow = format!("1{}", "0".repeat(places as usize));
                format!("CAST(CAST(CAST({v} AS {}) * {pow} AS {}) AS {t})", dec(places), dec(0))
            };
            // A float is rounded from its shortest decimal text, and never cast to a
            // decimal directly: Postgres makes that cast through 15 significant digits (6
            // for a `real`), and DuckDB makes it by multiplying in floating point, in
            // single precision before 2.0. A `real` is widened first, which is exact. NaN
            // and the infinities have no decimal text and keep their names.
            //
            // From 2^54 up, the shortest form of some doubles is exactly halfway between two
            // of them, as 1e23 is. Postgres prints none of those forms, and DuckDB about half.
            // Each has 16 digits at most. So a double that large is written with 15 digits
            // and with 16, and the first of the two that reads back is its form. Where neither
            // does, the form is what the store prints. A Spark on Java 17 prints some doubles
            // that large with a digit too many, and BigQuery prints any that 15 digits are not
            // enough for with 17, so there every form is tried.
            let large = 1u64 << 54;
            match (d, family) {
                // The cast to a numeric gives 15 digits, and `to_char` 16. A session whose
                // `extra_float_digits` is under 1 prints no more than 15 of any float, so that
                // two of them can have one text. So what is printed is read back too, in each
                // row: a statement planned under one setting can run under another, and a probe
                // with no row in it is answered by the planner. The refusal has the float in it
                // for the same reason, or the planner would refuse every query. None of this is
                // a subquery, with which Postgres before 17 would not read a table in parallel.
                //
                // Each form is read back as the very expression that is used. An index can hold
                // one, made under another setting, and an index-only scan then gives what it
                // holds: with only the text read back, a short number from an index would pass.
                (Dialect::Postgres, Family::Float) => {
                    let f = format!("CAST({v} AS DOUBLE PRECISION)");
                    let text = format!("CAST({f} AS {t})");
                    let printed = format!("CAST({text} AS NUMERIC)");
                    let fifteen = format!("CAST({f} AS NUMERIC)");
                    let sixteen =
                        format!("CAST(to_char({f}, '9.{}EEEE') AS NUMERIC)", "9".repeat(15));
                    let is_it = |made: &str| format!("CAST({made} AS DOUBLE PRECISION) = {f}");
                    let shortest = format!(
                        "CASE WHEN abs({f}) >= {large} AND {} THEN {fifteen} WHEN abs({f}) >= {large} AND {} THEN \
                         {sixteen} WHEN {} THEN {printed} ELSE CAST(left({text}, 0) || 'a float is printed short: \
                         extra_float_digits is under 1, or was when an index was made' AS NUMERIC) END",
                        is_it(&fifteen),
                        is_it(&sixteen),
                        is_it(&printed)
                    );
                    format!(
                        "CASE WHEN {f} IN ('NaN', 'Infinity', '-Infinity') THEN CAST({f} AS {t}) ELSE {} END",
                        scaled(&shortest)
                    )
                }
                // DuckDB 1.5 rounds a text such as `5e-08` away from zero wherever the
                // cut is, and makes it 0.000001. So what is under half of the last place
                // is 0 before any text is made. That is exact: of two doubles the
                // smaller has the smaller shortest form, and the double nearest to the
                // tie has the tie itself as its own.
                //
                // Before 2.0.1 it prints 2^81 as it prints 2^82, and 2^91 as 2^92, and it
                // takes some numbers of 39 digits for a DECIMAL(38). So its text is read back
                // too, and what is too large is no number by the time it is cast.
                (Dialect::DuckDb, Family::Float) => {
                    let f = format!("CAST({v} AS DOUBLE)");
                    let printed = format!("CAST({f} AS {t})");
                    let digits = |n: u32| format!("printf('%.{}e', {f})", n - 1);
                    let reads_back =
                        |text: &str| format!("WHEN CAST({text} AS DOUBLE) = {f} THEN {text}");
                    let shortest = format!(
                        "CASE WHEN abs({f}) < {large} THEN {printed} WHEN abs({f}) >= CAST('1e{}' AS DOUBLE) THEN 'a \
                         number of more than 38 digits' {} {} {} ELSE {} END",
                        38 - places,
                        reads_back(&digits(15)),
                        reads_back(&digits(16)),
                        reads_back(&printed),
                        digits(17)
                    );
                    format!(
                        "CASE WHEN isnan({f}) THEN 'NaN' WHEN isinf({f}) THEN CASE WHEN {f} > 0 THEN 'Infinity' ELSE \
                         '-Infinity' END WHEN abs({f}) < CAST('5e-{}' AS DOUBLE) THEN '0' ELSE {} END",
                        places + 1,
                        scaled(&shortest)
                    )
                }
                (Dialect::Databricks, Family::Float) => {
                    let f = format!("CAST({v} AS DOUBLE)");
                    let text = format!(
                        "CASE WHEN ABS({f}) < {large} THEN CAST({f} AS {t}) ELSE CONCAT(CASE WHEN {f} < 0 THEN '-' \
                         ELSE '' END, {}) END",
                        databricks_digits(&f)
                    );
                    format!(
                        "CASE WHEN {f} IS NULL THEN NULL WHEN isnan({f}) THEN 'NaN' WHEN {f} = CAST('Infinity' AS \
                         DOUBLE) THEN 'Infinity' WHEN {f} = CAST('-Infinity' AS DOUBLE) THEN '-Infinity' WHEN \
                         ABS({f}) >= 1E{} THEN raise_error('{TOO_WIDE}') ELSE {} END",
                        38 - places,
                        scaled(&text)
                    )
                }
                (Dialect::BigQuery, Family::Float) => {
                    let try_digits = |n: u32| {
                        let text = format!("FORMAT('%.{}e', {v})", n - 1);
                        format!("WHEN CAST({text} AS FLOAT64) = {v} THEN {text}")
                    };
                    let powers = POWERS
                        .map(|p| format!("WHEN ABS({v}) = {p} THEN IF({v} < 0, '-{p}', '{p}')"))
                        .join(" ");
                    let text = format!(
                        "CASE {} {} {powers} ELSE FORMAT('%.16e', {v}) END",
                        try_digits(15),
                        try_digits(16)
                    );
                    format!(
                        "CASE WHEN IS_NAN({v}) THEN 'NaN' WHEN IS_INF({v}) THEN IF({v} > 0, 'Infinity', '-Infinity') \
                         WHEN ABS({v}) >= CAST('1e{}' AS FLOAT64) THEN ERROR('{TOO_WIDE}') ELSE {} END",
                        38 - places,
                        scaled(&text)
                    )
                }
                _ => scaled(v),
            }
        }
        CompareAs::Boolean => format!("CASE WHEN {v} THEN '1' WHEN NOT {v} THEN '0' END"),
        CompareAs::Date => match d {
            Dialect::Postgres => format!("CAST({v} - DATE '1970-01-01' AS {t})"),
            // DuckDB subtracts an infinite date like any other and gives a number.
            // Postgres refuses it, and so must this.
            Dialect::DuckDb => format!(
                "CASE WHEN {v} IS NULL THEN NULL WHEN isfinite({v}) THEN CAST({v} - DATE '1970-01-01' AS {t}) ELSE {} \
                 END",
                duckdb_fails("an infinite date has no day number")
            ),
            Dialect::Redshift | Dialect::Snowflake => {
                format!("CAST(DATEDIFF(day, DATE '1970-01-01', {v}) AS {t})")
            }
            Dialect::BigQuery => format!("CAST(UNIX_DATE({v}) AS {t})"),
            Dialect::Databricks => format!("CAST(unix_date({v}) AS {t})"),
        },
        CompareAs::Timestamp => match d {
            // A BIGINT refuses what the spec does: an infinite one, and the microseconds that
            // pass 64 bits, as those of Postgres's last 29 years do. The first 42 of them get
            // by: that near the end, EXTRACT rounds to a ten-thousandth of a second.
            Dialect::Postgres => {
                format!("CAST(CAST(EXTRACT(EPOCH FROM {v}) * 1000000 AS BIGINT) AS {t})")
            }
            Dialect::Redshift => {
                format!("CAST(DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00', {v}) AS {t})")
            }
            Dialect::Snowflake => format!("CAST(DATE_PART(epoch_microsecond, {v}) AS {t})"),
            Dialect::BigQuery => match family {
                // Told the zone, since a script can set another as its own.
                Family::Timestamp { zoned: false } => {
                    format!("CAST(UNIX_MICROS(TIMESTAMP({v}, 'UTC')) AS {t})")
                }
                _ => format!("CAST(UNIX_MICROS({v}) AS {t})"),
            },
            // A Databricks TIMESTAMP is an instant. A TIMESTAMP_NTZ is a wall-clock
            // reading, and a cast to TIMESTAMP would read it in the session's time zone,
            // so its microseconds are counted from its own date and fields, which no
            // zone enters. `minute` is an INT, and an INT times this literal would be one
            // too, which 36 minutes overflows.
            Dialect::Databricks => match family {
                Family::Timestamp { zoned: false } => format!(
                    "CAST(unix_date(CAST({v} AS DATE)) * 86400000000 + hour({v}) * 3600000000 + CAST(minute({v}) AS \
                     BIGINT) * 60000000 + CAST(extract(SECOND FROM {v}) * 1000000 AS BIGINT) AS {t})"
                ),
                _ => format!("CAST(unix_micros(CAST({v} AS TIMESTAMP)) AS {t})"),
            },
            // `epoch_us` reads a TIMESTAMP as UTC and a TIMESTAMPTZ as the instant it is.
            // It gives NULL for an infinite one, which would digest as a real NULL does. And
            // it takes the microseconds of a TIMESTAMP_NS in three ways: towards zero on
            // 1.5, to the nearest on 2.0.0, towards the past on 2.0.1. The spec's way is the
            // last, so for that type it is done here, and divided first: the least of them have
            // no room to have anything taken from them. A TIMESTAMP_S and a TIMESTAMP_MS are
            // made a TIMESTAMP first: 2.0.1 goes by nanoseconds otherwise, and refuses a year
            // past 2262, such as the 9999 of an end date. `typeof` is known before a row is
            // read. A TIMESTAMPTZ has one precision, and a session can forbid the cast.
            Dialect::DuckDb => {
                let count = match family {
                    Family::Timestamp { zoned: true } => format!("epoch_us({v})"),
                    _ => format!(
                        "CASE typeof({v}) WHEN 'TIMESTAMP_NS' THEN epoch_ns({v}) // 1000 - CASE WHEN epoch_ns({v}) % \
                         1000 < 0 THEN 1 ELSE 0 END WHEN 'TIMESTAMP_S' THEN epoch_us(CAST({v} AS TIMESTAMP)) WHEN \
                         'TIMESTAMP_MS' THEN epoch_us(CAST({v} AS TIMESTAMP)) ELSE epoch_us({v}) END"
                    ),
                };
                format!(
                    "CASE WHEN {v} IS NULL THEN NULL WHEN isfinite({v}) THEN CAST({count} AS {t}) ELSE {} END",
                    duckdb_fails("an infinite timestamp has no microseconds")
                )
            }
        },
        CompareAs::Text => match d {
            // Postgres `char(n)` drops its padding on the way to text, and `uuid`
            // and `name` need the cast to be text at all.
            Dialect::Postgres => format!("CAST({v} AS {t})"),
            // DuckDB's `LENGTH` does not take a `UUID`. A text keeps its column's collation,
            // and DuckDB does not join two texts that have different ones.
            Dialect::DuckDb => format!("CAST({v} AS {t}) COLLATE \"binary\""),
            // A text on Databricks can hold bytes that are not UTF-8, and its LENGTH takes the
            // first byte's word for how many follow. So X'E2' beside `1:y` had the row text of
            // X'E2333A' beside `y`. The check is on Databricks SQL, and on its runtime from 15.4.
            // A `char(n)` comes with its padding, and RTRIM takes off spaces alone.
            Dialect::Databricks => match family {
                Family::Padded => format!("RTRIM(validate_utf8({v}))"),
                _ => format!("validate_utf8({v})"),
            },
            _ => v.to_string(),
        },
    }
}

/// A text for DuckDB that cannot be made: its error says `why`. It is a cast, and not
/// `error()`, which DuckDB counts as volatile. A cell names its text twice, once for the
/// length, and one that has `error()` in it is computed twice.
fn duckdb_fails(why: &str) -> String {
    format!("CAST(CAST('{why}' AS BIGINT) AS VARCHAR)")
}

/// One cell: `length:text`, or `N` for NULL. `expr` is a [`canonical`] text.
pub fn cell(d: Dialect, expr: &str) -> String {
    let length = match d {
        // Counted in UTF-8, whatever encoding the database is in: one in `SQL_ASCII` counts
        // bytes, and one in `EUC_JIS_2004` has characters that are two.
        Dialect::Postgres => format!("LENGTH(CONVERT_TO({expr}, 'UTF8'), 'UTF8')"),
        _ => format!("LENGTH({expr})"),
    };
    format!(
        "COALESCE(CAST({length} AS {}) || ':' || {expr}, 'N')",
        text_type(d)
    )
}

/// The row's text: its cells, concatenated. The cells must already be in the order
/// of their columns' names ([`crate::row_digest::folded`]).
pub fn row_text(d: Dialect, cells: &[String]) -> String {
    // A row of no columns is the empty text, as it is for the Rust reference.
    if cells.is_empty() {
        return "''".to_string();
    }
    match d {
        // DuckDB nests `a || b || c` one level a column and stops at 1,000, and Spark finds
        // that many too complex to parse, so a table of more columns than that could not be
        // digested. No cell is NULL, which is where the two differ.
        Dialect::DuckDb | Dialect::Databricks => format!("CONCAT({})", cells.join(", ")),
        _ => cells.join(" || "),
    }
}

/// The digest of a row text, as an integer expression: 60 bits of its MD5.
pub fn row_digest(d: Dialect, row: &str) -> String {
    match d {
        // The bytes of UTF-8, whatever encoding the database is in.
        Dialect::Postgres => format!(
            "CAST(CAST('x' || SUBSTR(MD5(CONVERT_TO({row}, 'UTF8')), 1, 15) AS BIT(60)) AS BIGINT)"
        ),
        Dialect::Redshift => format!("STRTOL(SUBSTRING(MD5({row}), 1, 15), 16)"),
        Dialect::Snowflake => format!("TO_NUMBER(SUBSTR(MD5({row}), 1, 15), 'XXXXXXXXXXXXXXX')"),
        Dialect::BigQuery => {
            format!("CAST(CONCAT('0x', SUBSTR(TO_HEX(MD5({row})), 1, 15)) AS INT64)")
        }
        Dialect::Databricks => format!("CAST(conv(substr(md5({row}), 1, 15), 16, 10) AS BIGINT)"),
        Dialect::DuckDb => format!("CAST(('0x' || SUBSTR(MD5({row}), 1, 15)) AS BIGINT)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The form shown to work on a live Postgres. A change
    /// here changes every digest, so it should be a change someone reviewed.
    #[test]
    fn the_postgres_forms_are_the_ones_shown_to_work() {
        let d = Dialect::Postgres;
        let amount = canonical(
            d,
            r#"t."amount""#,
            CompareAs::Scaled {
                places: 2,
                round: false,
            },
            Family::Exact { scale: Some(2) },
        );
        assert_eq!(
            amount,
            r#"CAST(CAST(CAST(t."amount" AS DECIMAL(38, 2)) * 100 AS DECIMAL(38, 0)) AS TEXT)"#
        );
        assert_eq!(
            cell(d, "x"),
            "COALESCE(CAST(LENGTH(CONVERT_TO(x, 'UTF8'), 'UTF8') AS TEXT) || ':' || x, 'N')"
        );
        assert_eq!(
            canonical(d, "dt", CompareAs::Date, Family::Date),
            "CAST(dt - DATE '1970-01-01' AS TEXT)"
        );
        assert_eq!(
            row_digest(d, "r"),
            "CAST(CAST('x' || SUBSTR(MD5(CONVERT_TO(r, 'UTF8')), 1, 15) AS BIT(60)) AS BIGINT)"
        );
        assert_eq!(
            canonical(
                d,
                "n",
                CompareAs::Scaled {
                    places: 0,
                    round: false
                },
                Family::Exact { scale: Some(0) }
            ),
            "CAST(CAST(n AS DECIMAL(38, 0)) AS TEXT)"
        );
    }

    /// A Postgres float is rounded from its text, not cast to a decimal directly. What it
    /// prints for each kind of double is held to in the corpus.
    #[test]
    fn a_postgres_float_goes_through_its_shortest_text() {
        let d = Dialect::Postgres;
        let rounded = CompareAs::Scaled {
            places: 6,
            round: true,
        };
        let f = "CAST(v AS DOUBLE PRECISION)";
        assert_eq!(
            canonical(d, "v", rounded, Family::Float),
            format!(
                "CASE WHEN {f} IN ('NaN', 'Infinity', '-Infinity') THEN CAST({f} AS TEXT) ELSE CAST(CAST(CAST(CASE \
                 WHEN abs({f}) >= 18014398509481984 AND CAST(CAST({f} AS NUMERIC) AS DOUBLE PRECISION) = {f} THEN \
                 CAST({f} AS NUMERIC) WHEN abs({f}) >= 18014398509481984 AND CAST(CAST(to_char({f}, \
                 '9.999999999999999EEEE') AS NUMERIC) AS DOUBLE PRECISION) = {f} THEN CAST(to_char({f}, \
                 '9.999999999999999EEEE') AS NUMERIC) WHEN CAST(CAST(CAST({f} AS TEXT) AS NUMERIC) AS DOUBLE \
                 PRECISION) = {f} THEN CAST(CAST({f} AS TEXT) AS NUMERIC) ELSE CAST(left(CAST({f} AS TEXT), 0) || \
                 'a float is printed short: extra_float_digits is under 1, or was when an index was made' AS \
                 NUMERIC) END AS DECIMAL(38, 6)) * 1000000 AS DECIMAL(38, 0)) AS TEXT) END"
            )
        );
        // A numeric with no declared scale is rounded too, but it is exact as it is.
        assert_eq!(
            canonical(d, "v", rounded, Family::Exact { scale: None }),
            "CAST(CAST(CAST(v AS DECIMAL(38, 6)) * 1000000 AS DECIMAL(38, 0)) AS TEXT)"
        );
    }

    #[test]
    fn every_store_gets_its_own_spelling_of_the_same_canonical_forms() {
        let ts = Family::Timestamp { zoned: false };
        let expect = [
            (
                Dialect::Redshift,
                "STRTOL(SUBSTRING(MD5(",
                "DATEDIFF(microsecond, TIMESTAMP '1970-01-01 00:00:00'",
                "DATEDIFF(day, DATE '1970-01-01'",
            ),
            (
                Dialect::Snowflake,
                "TO_NUMBER(SUBSTR(MD5(",
                "DATE_PART(epoch_microsecond",
                "DATEDIFF(day, DATE '1970-01-01'",
            ),
            (
                Dialect::BigQuery,
                "CAST(CONCAT('0x', SUBSTR(TO_HEX(MD5(",
                "UNIX_MICROS(TIMESTAMP(v, 'UTC'))",
                "UNIX_DATE(",
            ),
            (
                Dialect::Databricks,
                "conv(substr(md5(",
                "hour(v) * 3600000000 + CAST(minute(v) AS BIGINT) * 60000000",
                "unix_date(",
            ),
        ];
        for (d, digest, timestamp, date) in expect {
            assert!(row_digest(d, "r").contains(digest), "{d:?}");
            assert!(
                canonical(d, "v", CompareAs::Timestamp, ts).contains(timestamp),
                "{d:?}"
            );
            assert!(
                canonical(d, "v", CompareAs::Date, Family::Date).contains(date),
                "{d:?}"
            );
            let q = quoted(d, "ok");
            assert_eq!(
                canonical(d, &q, CompareAs::Boolean, Family::Boolean),
                format!("CASE WHEN {q} THEN '1' WHEN NOT {q} THEN '0' END")
            );
        }
        // A zoned BigQuery TIMESTAMP is already an instant and is not converted.
        assert_eq!(
            canonical(
                Dialect::BigQuery,
                "v",
                CompareAs::Timestamp,
                Family::Timestamp { zoned: true }
            ),
            "CAST(UNIX_MICROS(v) AS STRING)"
        );
    }

    /// The forms run on DuckDB 1.5.6, 2.0.0 and 2.0.1.
    #[test]
    fn duckdb_has_its_own_forms_where_it_needs_them() {
        let d = Dialect::DuckDb;
        let rounded = CompareAs::Scaled {
            places: 6,
            round: true,
        };
        let f = "CAST(v AS DOUBLE)";
        assert_eq!(
            canonical(d, "v", rounded, Family::Float),
            format!(
                "CASE WHEN isnan({f}) THEN 'NaN' WHEN isinf({f}) THEN CASE WHEN {f} > 0 THEN 'Infinity' ELSE \
                 '-Infinity' END WHEN abs({f}) < CAST('5e-7' AS DOUBLE) THEN '0' ELSE CAST(CAST(REPLACE(CAST(CAST(CASE \
                 WHEN abs({f}) < 18014398509481984 THEN CAST({f} AS VARCHAR) WHEN abs({f}) >= CAST('1e32' AS DOUBLE) \
                 THEN 'a number of more than 38 digits' WHEN CAST(printf('%.14e', {f}) AS DOUBLE) = {f} THEN \
                 printf('%.14e', {f}) WHEN CAST(printf('%.15e', {f}) AS DOUBLE) = {f} THEN printf('%.15e', {f}) WHEN \
                 CAST(CAST({f} AS VARCHAR) AS DOUBLE) = {f} THEN CAST({f} AS VARCHAR) ELSE printf('%.16e', {f}) END \
                 AS DECIMAL(38, 6)) AS VARCHAR), '.', '') AS HUGEINT) AS VARCHAR) END"
            )
        );
        // Only a float goes through its text: a decimal is exact as it is.
        assert_eq!(
            canonical(d, "v", rounded, Family::Exact { scale: None }),
            "CAST(CAST(REPLACE(CAST(CAST(v AS DECIMAL(38, 6)) AS VARCHAR), '.', '') AS HUGEINT) AS VARCHAR)"
        );
        assert_eq!(
            canonical(
                d,
                "v",
                CompareAs::Timestamp,
                Family::Timestamp { zoned: false }
            ),
            "CASE WHEN v IS NULL THEN NULL WHEN isfinite(v) THEN CAST(CASE typeof(v) WHEN 'TIMESTAMP_NS' THEN \
             epoch_ns(v) // 1000 - CASE WHEN epoch_ns(v) % 1000 < 0 THEN 1 ELSE 0 END WHEN 'TIMESTAMP_S' THEN \
             epoch_us(CAST(v AS TIMESTAMP)) WHEN 'TIMESTAMP_MS' THEN epoch_us(CAST(v AS TIMESTAMP)) ELSE \
             epoch_us(v) END AS VARCHAR) ELSE CAST(CAST('an infinite timestamp has no microseconds' AS BIGINT) AS \
             VARCHAR) END"
        );
        // A session can forbid casting an instant to a wall-clock time, so none is cast.
        assert_eq!(
            canonical(
                d,
                "v",
                CompareAs::Timestamp,
                Family::Timestamp { zoned: true }
            ),
            "CASE WHEN v IS NULL THEN NULL WHEN isfinite(v) THEN CAST(epoch_us(v) AS VARCHAR) ELSE CAST(CAST('an \
             infinite timestamp has no microseconds' AS BIGINT) AS VARCHAR) END"
        );
        assert_eq!(
            canonical(d, "v", CompareAs::Date, Family::Date),
            "CASE WHEN v IS NULL THEN NULL WHEN isfinite(v) THEN CAST(v - DATE '1970-01-01' AS VARCHAR) ELSE \
             CAST(CAST('an infinite date has no day number' AS BIGINT) AS VARCHAR) END"
        );
        assert_eq!(
            canonical(d, "v", CompareAs::Text, Family::Text),
            "CAST(v AS VARCHAR) COLLATE \"binary\""
        );
        assert_eq!(
            row_digest(d, "r"),
            "CAST(('0x' || SUBSTR(MD5(r), 1, 15)) AS BIGINT)"
        );
        assert_eq!(
            (text_type(d), wide_decimal(d), quoted(d, "a")),
            ("VARCHAR", "DECIMAL(38,0)", "\"a\"".to_string())
        );
    }

    /// The forms run on GoogleSQL's reference evaluator. BigQuery refuses a parameterized type
    /// in a CAST, which that does not.
    #[test]
    fn bigquery_has_its_own_forms_where_it_needs_them() {
        let d = Dialect::BigQuery;
        let at = |places| CompareAs::Scaled {
            places,
            round: false,
        };
        let refused =
            |n| format!("IF(ABS({n}) >= CAST('1e38' AS BIGNUMERIC), ERROR('{TOO_WIDE}'), ");
        let two = "ROUND(CAST(v AS BIGNUMERIC), 2) * 100";
        assert_eq!(
            canonical(d, "v", at(2), Family::Exact { scale: Some(2) }),
            refused(two) + &format!(r"REGEXP_REPLACE(CAST({two} AS STRING), r'\.0*$', ''))")
        );
        let zero = "ROUND(CAST(v AS BIGNUMERIC), 0)";
        assert_eq!(
            canonical(d, "v", at(0), Family::Exact { scale: Some(0) }),
            refused(zero) + &format!(r"REGEXP_REPLACE(CAST({zero} AS STRING), r'\.0*$', ''))")
        );
        let float = |places| canonical(d, "v", at(places), Family::Float);
        assert_eq!(
            float(6),
            "CASE WHEN IS_NAN(v) THEN 'NaN' WHEN IS_INF(v) THEN IF(v > 0, 'Infinity', '-Infinity') WHEN ABS(v) >= \
             CAST('1e32' AS FLOAT64) THEN ERROR('a number of more than 38 digits') ELSE \
             REGEXP_REPLACE(CAST(ROUND(CAST(CASE WHEN CAST(FORMAT('%.14e', v) AS FLOAT64) = v THEN FORMAT('%.14e', \
             v) WHEN CAST(FORMAT('%.15e', v) AS FLOAT64) = v THEN FORMAT('%.15e', v) WHEN ABS(v) = \
             6.189700196426902E26 THEN IF(v < 0, '-6.189700196426902E26', '6.189700196426902E26') WHEN ABS(v) = \
             5.316911983139664E36 THEN IF(v < 0, '-5.316911983139664E36', '5.316911983139664E36') ELSE \
             FORMAT('%.16e', v) END AS BIGNUMERIC), 6) * 1000000 AS STRING), r'\\.0*$', '') END"
        );
        for places in [0, 2, 6, 18] {
            assert!(!float(places).contains("NUMERIC("), "at {places} places");
        }
    }

    /// The forms run on Apache Spark 4.3.0. A number that cannot be written is an error in
    /// them, in a session where a cast that fails is NULL too.
    #[test]
    fn databricks_has_its_own_forms_where_it_needs_them() {
        let d = Dialect::Databricks;
        let at = |places| CompareAs::Scaled {
            places,
            round: false,
        };
        let exact = |places| {
            let family = Family::Exact {
                scale: Some(places),
            };
            canonical(d, "v", at(places), family)
        };
        let or_refused = |whole: &str| {
            format!(
                "CASE WHEN v IS NOT NULL THEN COALESCE(CAST({whole} AS STRING), raise_error('a number of more than 38 \
                 digits')) END"
            )
        };
        assert_eq!(exact(0), or_refused("TRY_CAST(v AS DECIMAL(38, 0))"));
        assert_eq!(
            exact(2),
            or_refused(
                "CAST(REPLACE(CAST(TRY_CAST(v AS DECIMAL(38, 2)) AS STRING), '.', '') AS DECIMAL(38, 0))"
            )
        );
        // From 7 places a session that is not ANSI writes a small number with an exponent.
        assert_eq!(
            exact(7),
            or_refused(
                "CASE WHEN ABS(TRY_CAST(v AS DECIMAL(38, 7))) < 1 THEN CAST(TRY_CAST(v AS DECIMAL(38, 7)) * 10000000 \
                 AS DECIMAL(38, 0)) ELSE CAST(REPLACE(CAST(TRY_CAST(v AS DECIMAL(38, 7)) AS STRING), '.', '') AS \
                 DECIMAL(38, 0)) END"
            )
        );
        let float = canonical(d, "v", at(6), Family::Float);
        let f = "CAST(v AS DOUBLE)";
        let names = format!(
            "CASE WHEN {f} IS NULL THEN NULL WHEN isnan({f}) THEN 'NaN' WHEN {f} = CAST('Infinity' AS DOUBLE) THEN \
             'Infinity' WHEN {f} = CAST('-Infinity' AS DOUBLE) THEN '-Infinity' WHEN ABS({f}) >= 1E32 THEN \
             raise_error('a number of more than 38 digits') ELSE COALESCE("
        );
        assert!(float.starts_with(&names), "{float}");
        let small =
            format!("CASE WHEN ABS({f}) < 18014398509481984 THEN CAST({f} AS STRING) ELSE ");
        assert!(float.contains(&small), "{float}");
        // Java's own printing of a large one is not in it.
        assert!(!float.contains("format_string"), "{float}");

        // A TIMESTAMP_NTZ must not pass through the session's time zone.
        let zoned = |zoned| {
            let family = Family::Timestamp { zoned };
            canonical(d, "v", CompareAs::Timestamp, family)
        };
        assert_eq!(
            zoned(true),
            "CAST(unix_micros(CAST(v AS TIMESTAMP)) AS STRING)"
        );
        assert_eq!(
            zoned(false),
            "CAST(unix_date(CAST(v AS DATE)) * 86400000000 + hour(v) * 3600000000 + CAST(minute(v) AS BIGINT) * 60000000 + \
             CAST(extract(SECOND FROM v) * 1000000 AS BIGINT) AS STRING)"
        );
        let text = |family| canonical(d, "v", CompareAs::Text, family);
        assert_eq!(
            (&*text(Family::Text), &*text(Family::Padded)),
            ("validate_utf8(v)", "RTRIM(validate_utf8(v))")
        );
    }

    #[test]
    fn a_row_is_its_cells_in_the_order_given() {
        let two = ["a".to_string(), "b".to_string()];
        assert_eq!(row_text(Dialect::Postgres, &two), "a || b");
        assert_eq!(row_text(Dialect::DuckDb, &two), "CONCAT(a, b)");
        assert_eq!(row_text(Dialect::Databricks, &two), "CONCAT(a, b)");
        for d in [Dialect::Postgres, Dialect::DuckDb] {
            assert_eq!(row_text(d, &[]), "''");
        }
        assert_eq!(quoted(Dialect::Postgres, "Mixed"), "\"Mixed\"");
        assert_eq!(quoted(Dialect::Databricks, "Mixed"), "`Mixed`");
    }
}
