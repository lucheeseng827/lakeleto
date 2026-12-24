//! How deep a query may nest, and the stack it is given for that.
//!
//! The SQL parser and DataFusion go over a query by functions that call themselves, once a level:
//! `a AND b AND c` is one inside the other, as are the terms of a sum, a `UNION`'s sides and the
//! tables of a join. Rust ends the whole process when a thread's stack is full, a server and all
//! that it runs for others with it, and a query of 25 KB could do that.
//!
//! DataFusion does take more stack by itself, in some of those functions and once less than 128 KB
//! are left. What they call goes down the same query with no such look, and needs more than that from
//! a few hundred levels on. So a stack here is enough for all of it, and DataFusion's never comes to
//! take more.
//!
//! A query is measured first, by loops where nothing bounds a recursion yet: its text before it is
//! parsed, and what was parsed before it is planned ([`parsed`]); then its plan, before that
//! is optimized ([`measured`]). One that nests deeper than [`LEVELS`] or [`IN_ALL`] is refused. Any
//! other is planned and run on a stack that is enough for its levels ([`stack_for`],
//! [`WORKER_STACK`]). Planning time grows with the square of the levels too, which is why there is not
//! just more stack.

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::ControlFlow;

use arrow_schema::DataType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Case, Distinct, Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::sql::parser::{DFParserBuilder, Statement};
use datafusion::sql::sqlparser::ast::{
    Expr as SqlExpr, ObjectName, Query, Select, SetExpr, TableFactor, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword::{
    self, ANALYZE, AND, ARRAY, AS, ELSE, END, EXCEPT, EXPLAIN, FORMAT, FROM, GROUP, HAVING,
    INTERSECT, INTERVAL, JOIN, LIMIT, ON, OR, ORDER, SELECT, STRUCT, THEN, UNION, VERBOSE, WHEN,
    WHERE,
};
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

use crate::error::{EngineError, Result};

/// Levels that one part of a query may nest: an expression, a `UNION` or the joins of one `FROM`. An
/// `AND` of so many conditions takes 4 seconds to plan and a sum of as many terms 5; so many joins
/// take many minutes.
pub(super) const LEVELS: usize = 2_000;

/// Levels that a query may nest in all, each of its `WITH` tables and subqueries with its own where
/// they are made of one another. That is more than it comes to, mostly: the optimizer puts the
/// conditions and the expressions of such tables into one another, but not all of them.
const IN_ALL: usize = 5_000;

/// Brackets inside one another, of any kind, before a query is parsed. The parser refuses more than
/// 50 levels in most places and counts none in others, such as a type (`ARRAY<ARRAY<…>>`).
const BRACKETS: usize = 100;

/// Levels a column's type may nest, as a list of lists of structs does. What reads a result (a
/// server's answer, a printed table) goes over a value by recursion too, on a thread of its own.
const TYPES: usize = 100;

const KB: usize = 1 << 10;
const DEBUG: bool = cfg!(debug_assertions);

/// Stack to plan one level of a query. The most that any kind of level was seen to touch is 19 KB
/// in a release build and 70 KB in a debug build, by a join; a condition of an `AND` touches 4 KB and
/// 23 KB. (Seen on a stack of 1 GB, by the pages that were touched: on one that is just enough,
/// DataFusion's taking more would hide what is needed.)
const LEVEL: usize = if DEBUG { 144 * KB } else { 32 * KB };

/// Stack to run one level of a plan, seen to touch 3 KB and 11 KB.
const RUN: usize = if DEBUG { 40 * KB } else { 12 * KB };

/// Sort keys, join keys and aggregates that count as one level. They are lists in a plan, of which a
/// running query makes a chain, as `a < 1 OR (a = 1 AND b < 2)`: at up to 2 KB for each, or 4 KB.
const KEYS: usize = 4;

/// Stack for the parser's own levels, of which [`BRACKETS`] bounds the ones that it does not:
/// 6 KB each in a release build and 35 KB in a debug build.
const PARSER: usize = if DEBUG { 5_120 * KB } else { 1_024 * KB };

/// Stack for a byte of a query's text: a chain is parsed by a loop, before it can be measured,
/// but freed level by level. A level is [`SHORTEST`] bytes at least and takes 97 bytes to free, or
/// 182 in a debug build.
const BYTE: usize = if DEBUG { 256 } else { 128 };

/// Bytes of the shortest level there is: `+1`.
const SHORTEST: usize = 2;

/// Stack for each thread that runs part of a query. Memory is taken only as a query reaches it.
pub(super) const WORKER_STACK: usize = PARSER + IN_ALL * RUN;

/// Stack that is enough to parse, plan and run `sql`. Of this too, memory is taken as it is reached,
/// though Windows counts all of it as used for as long.
pub(super) fn stack_for(sql: &str) -> usize {
    stack_to_read(sql) + (sql.len() / SHORTEST).min(IN_ALL) * LEVEL
}

/// Stack that is enough to take rows from `sql` once it is planned, and to free it. That much of it
/// does not go by the text, since a short one can have many levels: `a NATURAL JOIN b` has a key for
/// each column of the two.
pub(super) fn stack_to_read(sql: &str) -> usize {
    WORKER_STACK + sql.len() * BYTE
}

/// `run` on this thread, and on a stack of its own if this one has fewer than `bytes` left.
pub(super) fn on_stack<T>(bytes: usize, run: impl FnOnce() -> T) -> T {
    stacker::maybe_grow(bytes, bytes, run)
}

/// A value of a running query, which is freed on a stack of so many bytes: a plan's
/// streams hold one another.
pub(super) struct Deep<T> {
    value: Option<T>,
    stack: usize,
}

impl<T> Deep<T> {
    pub(super) fn new(value: T, stack: usize) -> Self {
        let value = Some(value);
        Self { value, stack }
    }

    /// `run` with the value, on that stack.
    pub(super) fn with<R>(&mut self, run: impl FnOnce(&mut T) -> R) -> R {
        let value = self.value.as_mut().expect("taken only when dropped");
        on_stack(self.stack, || run(value))
    }
}

impl<T> Drop for Deep<T> {
    fn drop(&mut self) {
        let value = self.value.take();
        on_stack(self.stack, || drop(value));
    }
}

fn too_deep(part: TooDeep) -> EngineError {
    EngineError::Query(match part {
        TooDeep::Part => format!(
            "this query nests more than {LEVELS} levels deep. Each condition of a long `a AND b AND \
             c`, each term of a sum, each UNION and each join is a level, and each branch of a `CASE` \
             that comes down to one condition, as `CASE … THEN 'a' … END = 'a'`; `IN (…)` takes a \
             list of values of any length as one"
        ),
        TooDeep::InAll => format!(
            "this query nests more than {IN_ALL} levels deep in all. A `WITH` table or a subquery made \
             of another has the levels of that one too, and each level of its own conditions, sums, \
             joins and sort keys"
        ),
        TooDeep::Brackets => {
            format!("this query has more than {BRACKETS} brackets inside one another")
        }
        TooDeep::Column(name) => {
            format!("the type of column `{name}` nests more than {TYPES} levels deep")
        }
    })
}

/// What of a query nests too deep.
enum TooDeep {
    Part,
    InAll,
    Brackets,
    Column(String),
}

/// The statements of `sql`, none of them nested deeper than can be planned. The caller runs this,
/// and frees what it returns, on [`stack_for`] the query.
pub(super) fn parsed(sql: &str) -> Result<VecDeque<Statement>> {
    let unparsed = |e: DataFusionError| EngineError::Query(format!("could not parse SQL: {e}"));
    let dialect = GenericDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| unparsed(ParserError::from(e).into()))?;
    if brackets(&tokens) > BRACKETS {
        return Err(too_deep(TooDeep::Brackets));
    }
    if explains(&tokens) > LEVELS {
        return Err(too_deep(TooDeep::Part));
    }
    let statements = DFParserBuilder::new(tokens)
        .with_dialect(&dialect)
        .build()
        .and_then(|mut parser| parser.parse_statements())
        .map_err(unparsed)?;
    for statement in &statements {
        if let ControlFlow::Break(part) = Walk::default().of(statement) {
            return Err(too_deep(part));
        }
    }
    Ok(statements)
}

/// The most `EXPLAIN`s after one another, each of which the parser goes into without a count. No more
/// than one can be planned.
fn explains(tokens: &[TokenWithSpan]) -> usize {
    let (mut most, mut run, mut format) = (0, 0, false);
    for TokenWithSpan { token, .. } in tokens {
        if matches!(token, Token::Whitespace(_)) {
            continue;
        }
        let keyword = match token {
            Token::Word(word) => Some(word.keyword),
            _ => None,
        };
        // `EXPLAIN ANALYZE VERBOSE FORMAT tree`, whose last is any word or text.
        run = match keyword {
            _ if format => run,
            Some(EXPLAIN) => run + 1,
            Some(ANALYZE | VERBOSE | FORMAT) => run,
            _ => 0,
        };
        format = !format && keyword == Some(FORMAT);
        most = most.max(run);
    }
    most
}

/// A bracket that is open, or the whole text.
#[derive(Default)]
struct Bracket {
    /// The `<` of `ARRAY<…>` or `STRUCT<…>`. It may turn out to have compared a column of that name.
    angle: Option<Keyword>,
    /// The levels around what is in it.
    around: usize,
    /// The levels of what ends right here: `int[][]` has two, and one more for each `[]` after it.
    here: usize,
    /// The levels of the deepest that has ended in it.
    within: usize,
    /// It is of a call that takes a type as text ([`CASTS`]).
    cast: bool,
    /// A comma was in it.
    comma: bool,
    /// It is in what gives such a call its type.
    typed: bool,
}

/// The functions that take a type as text: `arrow_cast(x, 'List(List(Int64))')`.
const CASTS: [&str; 2] = ["arrow_cast", "arrow_try_cast"];

impl Bracket {
    /// What comes next is not part of what ends here.
    fn next(&mut self) {
        self.within = self.within.max(std::mem::take(&mut self.here));
    }

    /// Whether a text in it may be a type: the type is the second argument of its call.
    fn takes_type(&self) -> bool {
        self.typed || (self.cast && self.comma)
    }
}

/// How many brackets of any kind are inside one another at the most, a type's `<` among them, and
/// what else takes the parser or a type a level deeper without a count: an `INTERVAL` that follows
/// another, and a `[…]` after a `[…]`, as in `int[][]`. Those of a type that is given as text count
/// too ([`CASTS`]).
fn brackets(tokens: &[TokenWithSpan]) -> usize {
    let (mut most, mut intervals) = (0, 0);
    let (mut before_last, mut last) = (&Token::EOF, &Token::EOF);
    let (mut outer, mut bracket) = (Vec::new(), Bracket::default());
    for TokenWithSpan { token, .. } in tokens {
        if matches!(token, Token::Whitespace(_)) {
            continue;
        }
        // One that can't stand here in a type, so that `array < 1` was a comparison. The parser stops
        // at it too, if it took this for a type.
        while bracket.angle.is_some_and(|of| !in_type(of, last, token)) {
            let (deepest, comma) = (bracket.here.max(bracket.within), bracket.comma);
            bracket = outer.pop().unwrap_or_default();
            bracket.within = bracket.within.max(deepest);
            bracket.comma |= comma;
        }
        let keyword = match token {
            Token::Word(word) => Some(word.keyword),
            _ => None,
        };
        let before = match last {
            Token::Word(word) => Some(word.keyword),
            _ => None,
        };
        // `t.array < 1` names a column.
        let angle = before.filter(|before| {
            *token == Token::Lt && matches!(before, ARRAY | STRUCT) && *before_last != Token::Period
        });
        let closes = match token {
            Token::RParen | Token::RBracket | Token::RBrace => usize::from(bracket.angle.is_none()),
            Token::Gt => usize::from(bracket.angle.is_some()),
            Token::ShiftRight if bracket.angle.is_some() => 2,
            _ => 0,
        };
        let opens = matches!(token, Token::LParen | Token::LBracket | Token::LBrace);
        if opens || angle.is_some() {
            let around = bracket.around + intervals + 1;
            let cast = matches!(last, Token::Word(name)
                if CASTS.iter().any(|cast| name.value.eq_ignore_ascii_case(cast)));
            let opened = Bracket {
                angle,
                around,
                cast,
                typed: bracket.takes_type(),
                ..Bracket::default()
            };
            outer.push(std::mem::replace(&mut bracket, opened));
        } else if closes > 0 {
            for at in 0..closes {
                if at > 0 && bracket.angle.is_none() {
                    break;
                }
                let deepest = bracket.here.max(bracket.within);
                bracket = outer.pop().unwrap_or_default();
                bracket.here = bracket.here.max(deepest) + 1;
            }
        } else {
            bracket.next();
            bracket.comma |= *token == Token::Comma;
        }
        intervals = match (keyword, before) {
            (Some(INTERVAL), Some(INTERVAL)) => intervals + 1,
            _ => 0,
        };
        most = most.max(bracket.around + intervals + bracket.here);
        if bracket.takes_type() && keyword.is_none() {
            most = most.max(bracket.around + brackets_in(&token.to_string()));
        }
        (before_last, last) = (last, token);
    }
    most
}

/// Whether `token` can come next in the angle brackets of a type, after `last`.
fn in_type(of: Keyword, last: &Token, token: &Token) -> bool {
    let named = matches!(last, Token::Lt | Token::Period);
    match token {
        // Any word may name a type or a field, but no type goes on with one of these.
        Token::Word(w) if of == ARRAY && !named => !matches!(
            w.keyword,
            AND | OR
                | WHEN
                | THEN
                | ELSE
                | END
                | AS
                | ARRAY
                | SELECT
                | FROM
                | JOIN
                | ON
                | WHERE
                | GROUP
                | HAVING
                | ORDER
                | LIMIT
                | UNION
                | EXCEPT
                | INTERSECT
        ),
        Token::Word(_) | Token::Period => true,
        Token::Comma | Token::Colon => of == STRUCT,
        // `ARRAY<` begins the type in it, if this one does.
        Token::Lt => matches!(last, Token::Word(w) if matches!(w.keyword, ARRAY | STRUCT)),
        Token::Gt | Token::ShiftRight => true,
        Token::LParen | Token::LBracket => true,
        Token::SingleQuotedString(_) | Token::DoubleQuotedString(_) => *last == Token::Period,
        _ => false,
    }
}

/// How many brackets of a type are open at once at the most in `text`.
fn brackets_in(text: &str) -> usize {
    let (mut most, mut open) = (0, 0usize);
    for byte in text.bytes() {
        match byte {
            b'(' => open += 1,
            b')' => open = open.saturating_sub(1),
            _ => {}
        }
        most = most.max(open);
    }
    most
}

/// Goes down a parsed statement and stops where it is too deep, so it needs no more stack than that.
///
/// A query has the levels of its deepest expression and those of its deepest table together: what a
/// table's columns are made of nests in what is made of them. And a `WITH` table is planned where it
/// is used. `WITH a AS (…), b AS (SELECT … FROM a)` is flat as it is written, and its `b` as deep as
/// both, so each has its levels kept, to be counted where its name is.
#[derive(Default)]
struct Walk {
    levels: usize,
    queries: Vec<Open>,
    /// Whether the next query is a table of the one around it: `FROM (SELECT …)`.
    derived: bool,
    /// The levels of each `WITH` table in scope, by its name in small letters. One of the same name
    /// further out is before it.
    with: HashMap<String, Vec<usize>>,
}

/// A query that [`Walk`] is in.
struct Open {
    /// The levels that its parts are at.
    at: usize,
    /// Those of its deepest expression, from there.
    expression: usize,
    /// Those of its deepest table, from there.
    table: usize,
    /// The most joins that a `SELECT` of it has: they nest as they are planned.
    joins: usize,
    /// How many subqueries its expressions have, each of which can be planned as a join.
    subqueries: usize,
    /// The windows that its functions are `OVER`: each that differs is a step of the plan.
    windows: HashSet<String>,
    derived: bool,
    /// Its `WITH` tables, each with its query's address.
    with: Vec<(*const Query, String)>,
}

impl Walk {
    fn of(&mut self, statement: &Statement) -> ControlFlow<TooDeep> {
        let mut inner = statement;
        while let Statement::Explain(explain) = inner {
            self.levels += 1;
            inner = &explain.statement;
        }
        match inner {
            Statement::Statement(statement) => statement.visit(self),
            _ => ControlFlow::Continue(()),
        }
    }

    /// At so many levels in all.
    fn in_all(levels: usize) -> ControlFlow<TooDeep> {
        if levels > IN_ALL {
            ControlFlow::Break(TooDeep::InAll)
        } else {
            ControlFlow::Continue(())
        }
    }

    /// At so many levels of one part.
    fn of_part(levels: usize) -> ControlFlow<TooDeep> {
        if levels > LEVELS {
            ControlFlow::Break(TooDeep::Part)
        } else {
            ControlFlow::Continue(())
        }
    }

    /// Into an expression of so many levels.
    fn down(&mut self, by: usize) -> ControlFlow<TooDeep> {
        self.levels += by;
        let mut expression = self.levels;
        if let Some(query) = self.queries.last_mut() {
            expression -= query.at;
            query.expression = query.expression.max(expression);
        }
        Self::of_part(expression)?;
        Self::in_all(self.levels)
    }

    fn up(&mut self, by: usize) -> ControlFlow<TooDeep> {
        self.levels -= by;
        ControlFlow::Continue(())
    }

    /// At a table of so many levels.
    fn table(&mut self, levels: usize) {
        if let Some(query) = self.queries.last_mut() {
            let levels = self.levels - query.at + levels;
            query.table = query.table.max(levels);
        }
    }

    /// A query's own level, one for each `|>` step after it, and one for each `UNION`, `EXCEPT` and
    /// `INTERSECT` in it, which nest on either side.
    fn query(query: &Query) -> usize {
        let mut levels = 1 + query.pipe_operators.len();
        let mut sides = vec![query.body.as_ref()];
        while let Some(side) = sides.pop() {
            if let SetExpr::SetOperation { left, right, .. } = side {
                levels += 1;
                sides.extend([left.as_ref(), right.as_ref()]);
            }
        }
        levels
    }

    /// The joins of a `SELECT`, those in brackets too: `FROM (a JOIN b ON …)`. Each may nest in any
    /// other, once they are planned.
    fn joins(select: &Select) -> usize {
        let mut from: Vec<_> = select.from.iter().collect();
        let mut joins = from.len().saturating_sub(1);
        while let Some(tables) = from.pop() {
            joins += tables.joins.len();
            let tables = std::iter::once(&tables.relation)
                .chain(tables.joins.iter().map(|join| &join.relation));
            from.extend(tables.filter_map(|table| match table {
                TableFactor::NestedJoin {
                    table_with_joins, ..
                } => Some(table_with_joins.as_ref()),
                _ => None,
            }));
        }
        joins
    }

    fn expr(expr: &SqlExpr) -> usize {
        match expr {
            SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_) | SqlExpr::Value(_) => 0,
            // `a[1][2]`, one function call around another once planned.
            SqlExpr::CompoundFieldAccess { access_chain, .. } => access_chain.len(),
            _ => 1,
        }
    }
}

impl Visitor for Walk {
    type Break = TooDeep;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<TooDeep> {
        let own = Self::query(query);
        Self::of_part(own)?;
        self.levels += own;
        let with = query.with.iter().flat_map(|with| &with.cte_tables);
        let with = with.map(|t| (&raw const *t.query, t.alias.name.value.to_lowercase()));
        self.queries.push(Open {
            at: self.levels,
            expression: 0,
            table: 0,
            joins: 0,
            subqueries: 0,
            windows: HashSet::new(),
            derived: std::mem::take(&mut self.derived),
            with: with.collect(),
        });
        Self::in_all(self.levels)
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<TooDeep> {
        let own = Self::query(query);
        self.levels -= own;
        let Some(open) = self.queries.pop() else {
            return ControlFlow::Continue(());
        };
        for (_, name) in &open.with {
            self.with.get_mut(name).and_then(Vec::pop);
        }
        let beside = open.subqueries + open.windows.len() + open.joins;
        let levels = own + open.expression + beside + open.table;
        Self::in_all(self.levels + levels)?;
        let Some(around) = self.queries.last_mut() else {
            return ControlFlow::Continue(());
        };
        let with = |(at, _): &&(*const Query, String)| std::ptr::eq(*at, query);
        if let Some((_, name)) = around.with.iter().find(with) {
            self.with.entry(name.clone()).or_default().push(levels);
        } else if open.derived {
            self.table(levels);
        } else {
            around.subqueries += 1;
            around.expression = around.expression.max(self.levels - around.at + levels);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<TooDeep> {
        let joins = Self::joins(select);
        if let Some(query) = self.queries.last_mut() {
            query.joins = query.joins.max(joins);
        }
        Self::of_part(joins)
    }

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<TooDeep> {
        self.levels += 1;
        self.table(0);
        self.derived = matches!(table, TableFactor::Derived { .. });
        Self::in_all(self.levels)
    }

    fn post_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<TooDeep> {
        self.up(1)
    }

    fn pre_visit_relation(&mut self, name: &ObjectName) -> ControlFlow<TooDeep> {
        // DataFusion looks for `a.b` among them too: `WITH "a.b" AS (…)`.
        let parts = name.0.iter().filter_map(|part| part.as_ident());
        let parts: Vec<&str> = parts.map(|part| part.value.as_str()).collect();
        let known = self.with.get(&parts.join(".").to_lowercase());
        let levels = known.and_then(|levels| levels.iter().max()).copied();
        self.table(levels.unwrap_or(0));
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<TooDeep> {
        self.down(Self::expr(expr))
    }

    fn post_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<TooDeep> {
        if let (SqlExpr::Function(f), Some(query)) = (expr, self.queries.last_mut()) {
            // Written out here, not before what is in it was found to end.
            query
                .windows
                .extend(f.over.as_ref().map(ToString::to_string));
        }
        self.up(Self::expr(expr))
    }
}

/// `plan`, unless it nests deeper than [`IN_ALL`], or a column in it than [`TYPES`]: a plan has some
/// levels more than its query, and a query can make a list of lists a level at a time.
pub(super) fn measured(plan: LogicalPlan) -> Result<LogicalPlan> {
    match Measure::default().plan(&plan) {
        Ok(_) => Ok(plan),
        Err(part) => Err(too_deep(part)),
    }
}

/// How many levels `ty` nests.
fn levels_of(ty: &DataType) -> usize {
    let (mut most, mut types) = (0, vec![(ty, 0)]);
    while let Some((ty, levels)) = types.pop() {
        most = most.max(levels);
        let mut within = |ty| types.push((ty, levels + 1));
        match ty {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
            | DataType::FixedSizeList(field, _)
            | DataType::Map(field, _)
            | DataType::RunEndEncoded(_, field) => within(field.data_type()),
            DataType::Struct(fields) => fields.iter().for_each(|f| within(f.data_type())),
            DataType::Union(fields, _) => fields.iter().for_each(|(_, f)| within(f.data_type())),
            DataType::Dictionary(_, values) => within(values),
            _ => {}
        }
    }
    most
}

/// The levels of a part of a plan and all below it.
#[derive(Clone, Copy, Default)]
struct Levels {
    /// Of the parts, one below another.
    parts: usize,
    /// Of their deepest expressions, one after another: the optimizer writes the columns of one part
    /// into the expressions of the next, and moves conditions together.
    expressions: usize,
}

/// The levels of each part of a plan by its address: one that a query refers to twice is in
/// the plan twice, and what is below it once.
#[derive(Default)]
struct Measure {
    parts: HashMap<*const LogicalPlan, Levels>,
    /// The levels that the columns of the tables nest: a file may hold what a query may not make.
    given: usize,
}

impl Measure {
    fn plan(&mut self, root: &LogicalPlan) -> std::result::Result<Levels, TooDeep> {
        let mut parts = vec![(root, false)];
        while let Some((part, seen_below)) = parts.pop() {
            if self.parts.contains_key(&std::ptr::from_ref(part)) {
                continue;
            }
            if !seen_below {
                parts.push((part, true));
                parts.extend(part.inputs().into_iter().map(|input| (input, false)));
                continue;
            }
            let mut levels = Levels::default();
            let mut joined = 0usize;
            for input in part.inputs() {
                let below = self.parts[&std::ptr::from_ref(input)];
                levels.parts = levels.parts.max(below.parts);
                levels.expressions = levels.expressions.max(below.expressions);
                // `(a JOIN b ON …) JOIN (c JOIN d ON …)` is made one join of four, with the
                // conditions of both. One that has a name, a `WITH` table's or `AS`, stays as it is.
                if matches!((part, input), (LogicalPlan::Join(_), LogicalPlan::Join(_))) {
                    joined = joined.saturating_add(below.expressions);
                }
            }
            levels.expressions = levels.expressions.max(joined);
            levels.parts += 1 + keys(part) / KEYS;
            let expressions = self.expressions(part)?;
            levels.expressions = levels.expressions.saturating_add(expressions);
            if levels.parts.saturating_add(levels.expressions) > IN_ALL {
                return Err(TooDeep::InAll);
            }
            self.columns(part)?;
            self.parts.insert(std::ptr::from_ref(part), levels);
        }
        Ok(self.parts[&std::ptr::from_ref(root)])
    }

    /// Whether the columns of `part` nest no more than they may.
    fn columns(&mut self, part: &LogicalPlan) -> std::result::Result<(), TooDeep> {
        for column in part.schema().fields() {
            let levels = levels_of(column.data_type());
            if matches!(part, LogicalPlan::TableScan(_)) {
                self.given = self.given.max(levels);
            } else if levels > TYPES.max(self.given) {
                return Err(TooDeep::Column(column.name().clone()));
            }
        }
        Ok(())
    }

    /// The levels of the deepest expression of `part`, and one for each subquery in any of them, which
    /// can become a join each, and those of the deepest subquery.
    fn expressions(&mut self, part: &LogicalPlan) -> std::result::Result<usize, TooDeep> {
        let (mut deepest, mut subqueries, mut below, mut too_deep) = (0, 0, 0, None);
        let walked = part.apply_expressions(|expr| {
            let mut exprs: Vec<(&Expr, usize, Option<&Expr>)> = vec![(expr, 0, None)];
            while let Some((expr, mut above, compared)) = exprs.pop() {
                if let Expr::Case(case) = expr {
                    let branches = chained(case, compared);
                    above += branches;
                    if branches > 0 && above > LEVELS {
                        too_deep = Some(TooDeep::Part);
                        return Ok(TreeNodeRecursion::Stop);
                    }
                }
                deepest = deepest.max(above);
                let subquery = match expr {
                    Expr::ScalarSubquery(subquery) => Some(subquery),
                    Expr::Exists(exists) => Some(&exists.subquery),
                    Expr::InSubquery(within) => Some(&within.subquery),
                    Expr::SetComparison(set) => Some(&set.subquery),
                    _ => None,
                };
                if let Some(subquery) = subquery {
                    subqueries += 1;
                    match self.plan(&subquery.subquery) {
                        Ok(levels) => below = below.max(levels.parts + levels.expressions),
                        Err(why) => {
                            too_deep = Some(why);
                            return Ok(TreeNodeRecursion::Stop);
                        }
                    }
                }
                // What the optimizer compares each branch of a `CASE` with, where it stands on the left.
                let comparison = match expr {
                    Expr::BinaryExpr(both) if matches!(both.op, Operator::Eq | Operator::NotEq) => {
                        Some((both.left.as_ref(), both.right.as_ref()))
                    }
                    Expr::InList(within) => match within.list.as_slice() {
                        [value] => Some((within.expr.as_ref(), value)),
                        _ => None,
                    },
                    Expr::Cast(cast) => compared.map(|value| (cast.expr.as_ref(), value)),
                    Expr::TryCast(cast) => compared.map(|value| (cast.expr.as_ref(), value)),
                    _ => None,
                };
                expr.apply_children(|child| {
                    let compared = comparison.filter(|(left, _)| std::ptr::eq(*left, child));
                    exprs.push((child, above + 1, compared.map(|(_, value)| value)));
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        match (too_deep, walked) {
            (Some(why), _) => Err(why),
            // Neither closure returns an error.
            (None, Err(_)) => Err(TooDeep::InAll),
            (None, Ok(_)) => Ok(deepest + subqueries + below),
        }
    }
}

/// The branches of a `CASE` that the optimizer makes a chain of conditions, each of them with all
/// that come before it. It does where all of them give `true` or `false`, one of the two at most twice;
/// and where all give a constant that is `compared` with another, by whether it is that one.
fn chained(case: &Case, compared: Option<&Expr>) -> usize {
    let otherwise = case.else_expr.as_deref();
    let ends = otherwise.is_none_or(constant);
    let compared = compared.filter(|with| ends && constant(with));
    let with = compared.and_then(value);
    let mut condition = compared.is_some() || otherwise.is_some_and(boolean);
    let (mut hits, mut misses) = (0, 0);
    for (_, then) in &case.when_then_expr {
        let gives = value(then);
        if gives.as_ref().is_some_and(ScalarValue::is_null) {
            continue;
        }
        let hit = match compared {
            Some(_) if constant(then) => gives.zip(with.as_ref()).map(|(a, b)| same(&a, b)),
            None if boolean(then) => {
                condition = true;
                gives.map(|gives| gives == ScalarValue::from(true))
            }
            _ => return 0,
        };
        match hit {
            Some(true) => hits += 1,
            Some(false) => misses += 1,
            // What it comes to is not known yet, as of `1 + 0`, and is taken to be the worse.
            None => {}
        }
    }
    if case.expr.is_none() && condition && (hits < 3 || (misses < 3 && ends)) {
        case.when_then_expr.len()
    } else {
        0
    }
}

/// Whether the optimizer may put a value in the place of `expr`.
fn constant(expr: &Expr) -> bool {
    let varies = |expr: &Expr| {
        Ok(expr.is_volatile_node()
            || matches!(
                expr,
                Expr::Column(_)
                    | Expr::OuterReferenceColumn(..)
                    | Expr::ScalarVariable(..)
                    | Expr::Placeholder(_)
                    | Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::SetComparison(_)
            ))
    };
    matches!(expr, Expr::Literal(..)) || !expr.exists(varies).unwrap_or(true)
}

/// Whether `expr` is a [`constant`] that is `true` or `false`.
fn boolean(expr: &Expr) -> bool {
    let type_of = || expr.get_type(&DFSchema::empty());
    constant(expr) && matches!(type_of(), Ok(DataType::Boolean) | Err(_))
}

/// What `expr` gives, if that is a value as it is written or a cast one, as `DATE '…'` is.
fn value(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value.clone()),
        Expr::Cast(cast) => value(&cast.expr)?.cast_to(cast.field.data_type()).ok(),
        _ => None,
    }
}

/// Whether two values are one, `1` and `'1'` too.
fn same(one: &ScalarValue, other: &ScalarValue) -> bool {
    let other = other.cast_to(&one.data_type());
    other.is_ok_and(|other| other == *one)
}

/// The keys and aggregates of `part` that a running query may make a chain of ([`KEYS`]).
fn keys(part: &LogicalPlan) -> usize {
    match part {
        LogicalPlan::Sort(sort) => sort.expr.len(),
        LogicalPlan::Join(join) => join.on.len(),
        LogicalPlan::Aggregate(aggregate) => aggregate.aggr_expr.len(),
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            distinct.on_expr.len() + distinct.sort_expr.as_ref().map_or(0, Vec::len)
        }
        _ => 0,
    }
}
