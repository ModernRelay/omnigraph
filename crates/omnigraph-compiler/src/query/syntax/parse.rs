//! The parser (the query language RFC, sections 5, 6 and 7).
//!
//! [`parse_source`] parses a source into the surface tree ([`super`]). Every refusal is a [`Refusal`]: a
//! diagnostic whose `suggestion` holds byte-range edits of the original
//! source and whose `fix` is derived from them (the construct the diagnostic
//! points at, with the edits applied), plus the construct's span. The
//! recognizers of the grammar (rules ending `_rec`, `arrow_traversal`,
//! `where_stmt`, …) are refused here with their edits; a lexical pass over a
//! refused source ([`super::foreign`]) adds the habits a grammar rule cannot
//! hold (single quotes, `<>`, `==`, `&&`, `!`, uppercase keywords, `?x`,
//! `--` and `#` comments) and composes their edits with the structural
//! refusal of the source they produce.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use pest::Parser;
use pest::error::{ErrorVariant, InputLocation};
use pest::iterators::Pair;

use crate::error::CompilerError;

use super::foreign;
use super::statement::{
    compiler_error_to_diagnostic, diagnostic_at, parse_branch_stmt, parse_commit_stmt,
    parse_edge_name, parse_load_stmt, parse_setting_stmt, parse_setting_target, parse_string_lit,
    parse_traversal_bounds, parse_unattached_base, position_of,
};
use super::*;
use super::{QueryParser, Rule};
use crate::query::codes::{
    Q001, Q002, Q004, Q005, Q007, Q008, Q009, Q011, Q012, Q013, Q014, Q015, Q016, Q019, Q020, Q023,
    Q024, Q025, Q026, Q027, T83,
};
use crate::query::diagnostic::{
    Applicability, LineIndex, Position, QueryCode, QueryDiagnostic, Suggestion, TextEdit,
};
use crate::query::file::{FileBody, MutationWriteMode, QueryDecl, QueryFile, SyntaxDecl};
use crate::query::syntax::{EdgeSelector, Traversal};
use crate::query::value::{AggFunc, CompOp, Literal};

/// A refusal: the diagnostic an agent reads, and the span of the construct it
/// points at (the span the derived `fix` text replaces).
#[derive(Debug, Clone)]
pub struct Refusal {
    /// Boxed, so a refusal stays small enough to travel in a `Result`.
    pub diagnostic: Box<QueryDiagnostic>,
    pub span: Option<(usize, usize)>,
}

impl From<QueryDiagnostic> for Refusal {
    fn from(diagnostic: QueryDiagnostic) -> Self {
        Self {
            diagnostic: Box::new(diagnostic),
            span: None,
        }
    }
}

impl Refusal {
    pub fn edits(&self) -> &[TextEdit] {
        self.diagnostic
            .suggestion
            .as_ref()
            .map_or(&[], |s| s.edits.as_slice())
    }
}

type R<T> = std::result::Result<T, Refusal>;

pub(super) const MACHINE: Applicability = Applicability::MachineApplicable;
const REVIEW: Applicability = Applicability::NeedsReview;

/// A refusal with edits; `fix` is the construct `span` with the edits that
/// fall inside it applied, followed by each edit outside it.
pub(crate) fn refusal(
    input: &str,
    code: QueryCode,
    message: impl Into<String>,
    span: (usize, usize),
    edits: Vec<TextEdit>,
    applicability: Applicability,
) -> Refusal {
    // A printed fix never holds two edits of one range, and keeps every
    // comment the edits replace.
    let mut edits = super::trivia::keep_comments(input, &non_overlapping(input.len(), &edits));
    let mut d = QueryDiagnostic::parse(code, message, Some(Position::at(input, span.0)));
    // A pest span may end after implicit whitespace; the construct ends at
    // its last token, and covers every edit that touches it.
    let mut span = (span.0, input[..span.1].trim_end().len().max(span.0));
    for e in &edits {
        if e.start <= span.1 && span.0 <= e.end {
            span = (span.0.min(e.start), span.1.max(e.end));
        }
    }
    if !edits.is_empty() {
        edits.sort_by_key(|e| (e.start, e.end));
        d = d
            .with_fix(derive_fix(input, span, &edits))
            .with_suggestion(Suggestion {
                applicability,
                edits,
            });
    }
    Refusal {
        diagnostic: Box::new(d),
        span: Some(span),
    }
}

/// A refusal with no mechanical fix: the note says what to write instead.
pub(crate) fn refusal_note(
    input: &str,
    code: QueryCode,
    message: impl Into<String>,
    span: (usize, usize),
    note: impl Into<String>,
) -> Refusal {
    Refusal {
        diagnostic: Box::new(
            QueryDiagnostic::parse(code, message, Some(Position::at(input, span.0))).with_fix(note),
        ),
        span: Some(span),
    }
}

/// The construct's text with the edits inside it applied; an edit outside it
/// is printed after it.
pub(crate) fn derive_fix(input: &str, span: (usize, usize), edits: &[TextEdit]) -> String {
    let edits = non_overlapping(input.len(), edits);
    let (inside, outside): (Vec<&TextEdit>, Vec<&TextEdit>) = edits
        .iter()
        .partition(|e| e.start >= span.0 && e.end <= span.1);
    let mut text = input[span.0..span.1].to_string();
    let mut sorted = inside;
    sorted.sort_by_key(|e| std::cmp::Reverse(e.start));
    for e in sorted {
        text.replace_range(e.start - span.0..e.end - span.0, &e.replacement);
    }
    if text.trim().is_empty() {
        text = format!("remove `{}`", input[span.0..span.1].trim());
    }
    for e in outside {
        text.push_str(&format!(
            "; and `{}` for `{}`",
            e.replacement,
            &input[e.start..e.end]
        ));
    }
    text
}

/// `edits` without overlaps, in source order: of two edits that overlap
/// (one habit's deletion inside another's), the one that starts first and
/// reaches furthest is kept, and an edit outside `input` is dropped, so
/// applying the rest can never slice past the text.
pub(crate) fn non_overlapping(input_len: usize, edits: &[TextEdit]) -> Vec<TextEdit> {
    let mut sorted: Vec<&TextEdit> = edits
        .iter()
        .filter(|e| e.start <= e.end && e.end <= input_len)
        .collect();
    sorted.sort_by_key(|e| (e.start, std::cmp::Reverse(e.end)));
    let mut kept: Vec<TextEdit> = Vec::new();
    for e in sorted {
        match kept.last() {
            Some(last) if e.start < last.end || last == e => {}
            _ => kept.push(e.clone()),
        }
    }
    kept
}

/// Apply `edits` to `input`, overlaps resolved by [`non_overlapping`].
pub fn apply_edits(input: &str, edits: &[TextEdit]) -> String {
    let mut out = input.to_string();
    for e in non_overlapping(input.len(), edits).iter().rev() {
        if out.is_char_boundary(e.start) && out.is_char_boundary(e.end) {
            out.replace_range(e.start..e.end, &e.replacement);
        }
    }
    out
}

pub(super) fn edit(start: usize, end: usize, replacement: impl Into<String>) -> TextEdit {
    TextEdit {
        start,
        end,
        replacement: replacement.into(),
    }
}

/// A pair's byte range, from its first token to the end of its last
/// ([`token_end`]).
fn span_of(p: &Pair<Rule>) -> (usize, usize) {
    (p.as_span().start(), token_end(p))
}

/// A pair's [`SourceSpan`], from its first token to its last.
fn source_span(p: &Pair<Rule>) -> SourceSpan {
    let (start, end) = span_of(p);
    SourceSpan::of(input_of(p), start, end)
}

/// A pair's byte range, from its first token to its last.
fn written_range(p: &Pair<Rule>) -> (usize, usize) {
    span_of(p)
}

/// The end of a pair's last token ([`token_end`]).
fn tend(_input: &str, p: &Pair<Rule>) -> usize {
    token_end(p)
}

fn input_of<'i>(p: &Pair<'i, Rule>) -> &'i str {
    p.as_span().get_input()
}

/// Where the last token of a parsed construct ends. A pair's span can run
/// on over the whitespace and comments the grammar skipped before a
/// lookahead that ends its rule; its tokens cannot. The construct's last
/// inner pair's last token is found the same way (a string literal is a
/// pair of its own), and what follows it inside the span holds only the
/// punctuation and keywords the rule wrote, whitespace and comments, so the
/// last of those that is not trivia ends the construct.
fn token_end(p: &Pair<Rule>) -> usize {
    let span = p.as_span();
    // Each pair's end is found once per parse: the spans at every level of a
    // nested construct ask for the ends of the pairs inside them again.
    let key = (input_of(p).as_ptr() as usize, span.start(), span.end());
    if let Some(end) = TOKEN_ENDS.with(|ends| ends.borrow().get(&key).copied()) {
        return end;
    }
    let end = crate::stack::deep(|| {
        // A pair with no inner pair is one token (a string literal, a keyword, a
        // name): its text, whatever it holds, is not trivia.
        if p.clone().into_inner().next().is_none() {
            return span.start() + p.as_str().trim_end().len();
        }
        // An inner pair's span can run on over trivia too: its own last token
        // is found the same way.
        let after = p
            .clone()
            .into_inner()
            .map(|inner| token_end(&inner))
            .max()
            .unwrap_or(span.start());
        let tail = &input_of(p).as_bytes()[after..span.end()];
        let mut end = 0;
        let mut i = 0;
        while i < tail.len() {
            match (tail[i], tail.get(i + 1)) {
                (b' ' | b'\t' | b'\r' | b'\n', _) => i += 1,
                (b'/', Some(b'/')) => {
                    i = tail[i..]
                        .iter()
                        .position(|b| *b == b'\n')
                        .map_or(tail.len(), |n| i + n);
                }
                (b'/', Some(b'*')) => {
                    i = tail[i + 2..]
                        .windows(2)
                        .position(|w| w == b"*/")
                        .map_or(tail.len(), |n| i + 2 + n + 2);
                }
                _ => {
                    i += 1;
                    end = i;
                }
            }
        }
        after + end
    });
    TOKEN_ENDS.with(|ends| ends.borrow_mut().insert(key, end));
    end
}

thread_local! {
    /// [`token_end`] of each pair of the parse in progress, by its input and
    /// span; [`structural_scoped`] clears it around each parse.
    static TOKEN_ENDS: std::cell::RefCell<HashMap<(usize, usize, usize), usize>> =
        std::cell::RefCell::new(HashMap::new());
}

/// A parsed construct's text, from its first token to its last
/// ([`token_end`]).
fn token_text<'i>(p: &Pair<'i, Rule>) -> &'i str {
    &input_of(p)[p.as_span().start()..token_end(p)]
}

/// `[start, end)` widened over the whitespace that follows it.
fn with_trailing_ws(input: &str, start: usize, end: usize) -> (usize, usize) {
    let rest = &input[end..];
    let ws = rest.len() - rest.trim_start_matches([' ', '\t', '\r', '\n']).len();
    (start, end + ws)
}

/// The per-declaration facts a fix needs: the node and edge bindings in
/// written order, every name the declaration binds, and whether a bare name
/// is admitted (inside the old `where` predicate only, to print its fix).
#[derive(Default)]
struct Ctx {
    bindings: Vec<(String, String)>,
    /// Every name the declaration writes as a variable, wherever it binds
    /// it (a parameter, a binding, a triple's ends, `let`, `from … as`, a
    /// return alias), and every name it declares in another spelling (bare
    /// or a string after `as`, SQL's `name = value`), as the refusal of that
    /// spelling writes it.
    vars: BTreeSet<String>,
    allow_bare: bool,
    /// The whole `order` keys of the read being built that are bare names,
    /// each with its span: a refused return alias renames its uses there.
    order_aliases: Vec<(String, (usize, usize))>,
}

thread_local! {
    static CTX: RefCell<Ctx> = RefCell::new(Ctx::default());
}

fn with_ctx<T>(f: impl FnOnce(&mut Ctx) -> T) -> T {
    CTX.with(|c| f(&mut c.borrow_mut()))
}

thread_local! {
    /// The refusals the builder recorded at its boundaries during the
    /// current [`structural`] parse.
    static RECOVERED: RefCell<Vec<Refusal>> = const { RefCell::new(Vec::new()) };
}

thread_local! {
    /// The non-canonical spellings of the current [`structural`] parse not
    /// yet given to their declaration: the lexical ones the normalizing pass
    /// found, then each `||` and `case` the builder lowers.
    static RESPELLINGS: RefCell<Vec<Respelling>> = const { RefCell::new(Vec::new()) };
}

fn respelled(code: &'static str, input: &str, span: (usize, usize), fix: String) {
    RESPELLINGS.with(|r| {
        let mut all = r.borrow_mut();
        // A construct built twice (a test checked before its list is built)
        // records its spelling once.
        if all
            .iter()
            .any(|x| x.code == code && (x.start, x.end) == span)
        {
            return;
        }
        all.push(Respelling {
            code,
            start: span.0,
            end: span.1,
            position: Position::at(input, span.0),
            written: input[span.0..span.1].to_string(),
            fix,
        })
    });
}

/// The respellings recorded within `span`, in source order, taken.
fn respellings_within(span: (usize, usize)) -> Respellings {
    RESPELLINGS.with(|r| {
        let mut all = r.borrow_mut();
        let mut mine = Vec::new();
        all.retain(|x| {
            let inside = span.0 <= x.start && x.end <= span.1;
            if inside {
                mine.push(x.clone());
            }
            !inside
        });
        mine.sort_by_key(|x| (x.start, x.end));
        Respellings(mine)
    })
}

/// The lexical non-canonical spellings of a source the grammar accepted
/// (the GQ 3 RFC, section 7): a keyword or registry name in another letter
/// case, `<>` and a single-quoted string. Each is recorded with its
/// canonical text, and the source is returned with its keywords lowercased
/// and `<>` written `!=`, edits of the same length, so the builder reads one
/// spelling at the same byte offsets.
fn lexical_respellings(input: &str, file: &Pair<Rule>) -> String {
    let mut normalized = input.as_bytes().to_vec();
    let mut found: Vec<(&'static str, (usize, usize), String)> = Vec::new();
    // A recognized construct of another language (`LIKE`, `BETWEEN … AND`)
    // is refused whole, its fix writing its keywords in GQ's spelling: its
    // letter case is no refusal of its own.
    let recognized: Vec<(usize, usize)> = file
        .clone()
        .into_inner()
        .flatten()
        .filter(|p| format!("{:?}", p.as_rule()).ends_with("_rec"))
        .map(|p| (p.as_span().start(), p.as_span().end()))
        .collect();
    for p in file.clone().into_inner().flatten() {
        let (s, e) = (p.as_span().start(), p.as_span().end());
        if recognized.iter().any(|&(rs, re)| rs <= s && e <= re) {
            continue;
        }
        let text = p.as_str();
        let rule = p.as_rule();
        let keyword = matches!(
            rule,
            Rule::agg_name
                | Rule::order_dir
                | Rule::bool_lit
                | Rule::stmt_keyword
                | Rule::load_kind
                | Rule::load_mode_name
                | Rule::infix_string_op
        ) || format!("{rule:?}").starts_with("kw_")
            || (rule == Rule::call_name
                && crate::query::check::is_registry_name(&text.to_ascii_lowercase()));
        match rule {
            _ if keyword && text.bytes().any(|b| b.is_ascii_uppercase()) => {
                // An annotation's name is `@` and a word; only a registry
                // or keyword spelling is lowered.
                if rule == Rule::annotation_name {
                    continue;
                }
                found.push(("L216", (s, e), text.to_ascii_lowercase()));
                normalized[s..e].make_ascii_lowercase();
            }
            Rule::comp_op if text == "<>" => {
                found.push(("L214", (s, e), "!=".to_string()));
                normalized[s..e].copy_from_slice(b"!=");
            }
            Rule::string_lit if text.starts_with('\'') => {
                if let Ok(value) = crate::error::decode_string_literal(text) {
                    found.push(("L215", (s, e), print::string(&value)));
                }
            }
            _ => {}
        }
    }
    // Each is a spelling another language gives a GQ form, refused with the
    // form as its fix (`Q014`); the builder reads the normalized source so
    // the refusals of the same text that do not follow from it are found too.
    for (code, span, fix) in found {
        recovered::<()>(Err(second_spelling(code, input, span, fix)));
    }
    String::from_utf8(normalized).expect("ASCII case and `<>` edits keep UTF-8")
}

/// `Q014` for a second spelling of a form the language spells once (the GQ
/// 3 RFC, 2026-12-04 and 2026-12-05): `||` for `concat`, `<>` for `!=`, a
/// single-quoted string, and a keyword or registry name in another letter
/// case; `code` names which, as the respelling records it.
fn second_spelling(code: &str, input: &str, span: (usize, usize), fix: String) -> Refusal {
    let written = &input[span.0..span.1];
    let message = match code {
        "L213" => format!("`||` is not GQ; a joined string is `{fix}`"),
        "L214" => "`<>` is not GQ; inequality is `!=`".to_string(),
        "L215" => "a string is double-quoted; a single-quoted one is not GQ".to_string(),
        _ => {
            format!("`{written}` is not GQ's spelling: keywords and registry names are lower case")
        }
    };
    refusal(
        input,
        Q014,
        message,
        span,
        vec![edit(span.0, span.1, fix)],
        MACHINE,
    )
}

/// A boundary of the builder (a declaration, an element, a return item, an
/// order key, a test, a statement, a parameter, an
/// annotation): a refusal is recorded and the builder goes on with the next
/// one, so every independent refusal of a source the grammar accepts is
/// reported. The tree of a source with a recorded refusal is never used.
fn recovered<T>(built: R<T>) -> Option<T> {
    match built {
        Ok(value) => Some(value),
        Err(refused) => {
            // The parse reports at most `MAX_PARSE_REFUSALS`; one past it
            // still marks the build refused.
            RECOVERED.with(|r| {
                let mut recorded = r.borrow_mut();
                if recorded.len() <= MAX_PARSE_REFUSALS {
                    recorded.push(refused);
                }
            });
            None
        }
    }
}

fn first_binding() -> Option<String> {
    with_ctx(|c| c.bindings.first().map(|(v, _)| v.clone()))
}

fn binding_of_type(ty: &str) -> Option<String> {
    with_ctx(|c| {
        c.bindings
            .iter()
            .find(|(_, t)| t == ty)
            .map(|(v, _)| v.clone())
    })
}

/// A variable name the declaration does not use: `x`, then the type's
/// initial, then `x1`, `x2`, ….
fn fresh_name(type_name: &str) -> String {
    with_ctx(|c| {
        let initial = type_name
            .trim_start_matches('@')
            .chars()
            .next()
            .map(|ch| ch.to_ascii_lowercase().to_string())
            .unwrap_or_else(|| "y".into());
        for candidate in ["x".to_string(), initial] {
            if !c.vars.contains(&candidate) {
                return candidate;
            }
        }
        (1..)
            .map(|n| format!("x{n}"))
            .find(|n| !c.vars.contains(n))
            .unwrap()
    })
}

/// The file as the front door hands it on: the settings, a statement body,
/// or one [`QueryDecl`] per declaration carrying its tree, its name,
/// metadata, parameters and write mode filled so every door can select and
/// describe it.
pub(crate) fn into_query_file(file: SourceFile) -> QueryFile {
    let settings = file.settings.clone();
    let file = Arc::new(file);
    let header = |index: usize| {
        let syntax = SyntaxDecl::new(Arc::clone(&file), index);
        let decl = syntax.decl();
        let metadata = |name: &str| {
            decl.annotations
                .iter()
                .find_map(|a| match a.args.as_deref() {
                    Some(
                        [AnnotationArg::Positional(AnnotationValue::Literal(Literal::String(s)))],
                    ) if a.name == name => Some(s.clone()),
                    _ => None,
                })
        };
        QueryDecl {
            name: decl.name.clone(),
            description: metadata("description"),
            instruction: metadata("instruction"),
            params: decl
                .params
                .iter()
                .map(|p| crate::query::file::Param {
                    name: p.name.clone(),
                    type_name: p.type_name.clone(),
                    nullable: p.nullable,
                    default: p.default.as_ref().map(crate::query::check::default_value),
                })
                .collect(),
            write_mode: decl.write_mode.clone(),
            syntax: syntax.clone(),
        }
    };
    let body = match &file.body {
        Body::Decls(decls) => FileBody::Queries((0..decls.len()).map(header).collect()),
        Body::Explain { before, .. } => FileBody::Explain(header(before.len())),
        Body::Statement(statement) => statement.0.clone(),
    };
    QueryFile { settings, body }
}

pub fn parse_source(input: &str) -> std::result::Result<SourceFile, QueryDiagnostic> {
    parse_source_with(input, None)
}

// The grammar never needs a schema. Only an edit that would choose a
// namespace for the author needs the checker's resolution of a bare name.
type UniqueTarget<'a> = Option<&'a dyn Fn(&str) -> bool>;

pub(crate) fn parse_source_with(
    input: &str,
    unique: UniqueTarget<'_>,
) -> std::result::Result<SourceFile, QueryDiagnostic> {
    match parse_source_all_with(input, unique) {
        (Some(file), refusals) if refusals.is_empty() => Ok(file),
        (_, refusals) => {
            Err(QueryDiagnostic::first_of(refusals).expect("a refused parse holds one"))
        }
    }
}

/// The most refusals one parse reports: a bound on the recovery loop.
const MAX_PARSE_REFUSALS: usize = 256;

/// Every refusal of the parse in source order, and the tree when the source
/// parses. After a parse refusal the parser resumes at the next element,
/// item, statement or declaration boundary ([`super::recover`]), so every
/// independent parse refusal is reported: a grammar refusal neutralizes the
/// unit that holds it and the source is parsed again; the builder records a
/// refusal at its boundaries and builds on. A source that parses is refused
/// only for repeating a declaration name (`T83`, one per later declaration,
/// a refusal of name resolution), and its tree is still returned so that the
/// type checker reports the declarations' own refusals beside them.
pub fn parse_source_all(input: &str) -> (Option<SourceFile>, Vec<QueryDiagnostic>) {
    parse_source_all_with(input, None)
}

pub(crate) fn parse_source_all_with(
    input: &str,
    unique: UniqueTarget<'_>,
) -> (Option<SourceFile>, Vec<QueryDiagnostic>) {
    let reparse = |text: &str| structural_refusals(text, unique);
    // The nesting bound before the grammar recurses, whichever door the
    // source came in by.
    if let Err(refused) = crate::query::depth::check_query_nesting(input) {
        return (None, vec![refused]);
    }
    let mut text = input.to_string();
    let mut out: Vec<QueryDiagnostic> = Vec::new();
    // The text before the last neutralization and the region it replaced.
    let mut last: Option<(String, (usize, usize))> = None;
    while out.len() < MAX_PARSE_REFUSALS {
        match structural(&text, unique) {
            Ok((file, names)) => {
                if out.is_empty() {
                    let duplicates = duplicate_declarations(input, &names)
                        .into_iter()
                        .map(|r| spanned(input, r))
                        .collect();
                    return (Some(file), duplicates);
                }
                break;
            }
            Err(Refused::Builder(refusals)) => {
                let room = MAX_PARSE_REFUSALS.saturating_sub(out.len());
                LineIndex::scope(&text, || {
                    for refused in refusals.into_iter().take(room) {
                        let at = refused.span.map_or_else(
                            || refused.diagnostic.position.map_or(0, |p| p.byte as usize),
                            |(start, _)| start,
                        );
                        let region = super::recover::region_at(&text, at);
                        out.push(spanned(
                            &text,
                            foreign::with_habits(&text, refused, reparse, region),
                        ));
                    }
                });
                break;
            }
            Err(Refused::Grammar(first)) => {
                let at = first.diagnostic.position.map_or(0, |p| p.byte as usize);
                // A refusal inside the unit just neutralized comes from the
                // neutralization, not the source: the unit around it is
                // neutralized instead.
                if let Some((before, region)) = &last
                    && region.0 <= at
                    && at <= region.1
                {
                    match super::recover::neutralize_parent(before, *region) {
                        Some(n) => {
                            last = Some((before.clone(), n.region));
                            text = n.text;
                            continue;
                        }
                        None => break,
                    }
                }
                let region = super::recover::region_at(&text, at);
                out.push(spanned(
                    &text,
                    foreign::with_habits(&text, first, reparse, region),
                ));
                match super::recover::neutralize(&text, at) {
                    Some(n) => {
                        last = Some((std::mem::replace(&mut text, n.text), n.region));
                    }
                    None => break,
                }
            }
        }
    }
    out.sort_by_key(|d| d.position.map_or(0, |p| p.byte));
    // Neutralizing keeps every byte offset but blanks a multi-byte
    // character into one space per byte, so a column counted in the
    // neutralized text can overcount: each line and column is counted again
    // in the source as written.
    LineIndex::scope(input, || {
        for d in &mut out {
            reposition(input, d);
        }
    });
    (None, out)
}

/// `d`'s positions counted again in `input` from their byte offsets.
fn reposition(input: &str, d: &mut QueryDiagnostic) {
    crate::stack::deep(|| {
        let again = |p: &mut Position| *p = Position::at(input, p.byte as usize);
        for p in d.position.iter_mut().chain(d.end.iter_mut()) {
            again(p);
        }
        if let Some(extra) = d.extra.as_mut() {
            for r in &mut extra.related {
                again(&mut r.position);
                again(&mut r.end);
            }
            for f in &mut extra.further {
                reposition(input, f);
            }
        }
    })
}

/// A refusal's diagnostic with the end of its construct's span.
fn spanned(input: &str, refused: Refusal) -> QueryDiagnostic {
    let mut d = *refused.diagnostic;
    if d.end.is_none()
        && let (Some(at), Some((_, end))) = (d.position, refused.span)
    {
        d.end = Some(Position::at(input, end.max(at.byte as usize)));
    }
    d
}

/// Every refusal of a structural parse, for the habit pass to reparse a
/// candidate.
fn structural_refusals(input: &str, unique: UniqueTarget<'_>) -> Vec<Refusal> {
    match structural(input, unique) {
        Ok(_) => Vec::new(),
        Err(Refused::Grammar(refused)) => vec![refused],
        Err(Refused::Builder(refusals)) => refusals,
    }
}

/// Why a structural parse refused a source: the grammar refused it, with no
/// tree past the refusal, or the builder refused constructs of a tree the
/// grammar accepted, each recorded at its boundary, in source order.
enum Refused {
    Grammar(Refusal),
    Builder(Vec<Refusal>),
}

/// A declaration's name as written and the byte range of the name.
type DeclName = (String, (usize, usize));

/// `T83`, once for each later declaration that repeats an earlier one's
/// name. A `Call` and every door that selects a declaration by name resolve
/// it among the source unit's declarations, comparing bytes
/// (case-sensitively, as `Call` resolution does), and need exactly one. The
/// refusal points at the later declaration's name, carries the first
/// declaration's name as its related span, names the line and column of
/// both, and suggests renaming the later one to a name no declaration of the
/// source uses; deleting it is the other fix, which the text names.
fn duplicate_declarations(input: &str, names: &[DeclName]) -> Vec<Refusal> {
    let mut first: HashMap<&str, (usize, usize)> = HashMap::new();
    let mut taken: Vec<String> = names.iter().map(|(name, _)| name.clone()).collect();
    let mut out = Vec::new();
    for (name, span) in names {
        let Some(earlier) = first.get(name.as_str()) else {
            first.insert(name, *span);
            continue;
        };
        let (was, at) = (Position::at(input, earlier.0), Position::at(input, span.0));
        let fresh = (2..)
            .map(|n| format!("{name}_{n}"))
            .find(|candidate| taken.iter().all(|used| used != candidate))
            .expect("an unbounded range holds a name no declaration uses");
        // Two renames of one pass never pick the same name.
        taken.push(fresh.clone());
        let mut diagnostic = QueryDiagnostic::typecheck(
            T83,
            format!(
                "`{name}` is declared twice in one source, at line {}, column {} and at line {}, column {}; a call or a request resolves a name to exactly one declaration",
                was.line, was.column, at.line, at.column
            ),
        )
        .with_fix(format!(
            "rename the later `{name}` (line {}, column {}) to `{fresh}`, or delete that declaration",
            at.line, at.column
        ))
        .with_suggestion(Suggestion {
            applicability: REVIEW,
            edits: vec![edit(span.0, span.1, fresh)],
        })
        .with_related(crate::query::diagnostic::RelatedSpan {
            position: was,
            end: Position::at(input, earlier.1),
            message: format!("the first declaration of `{name}`"),
        });
        diagnostic.position = Some(at);
        diagnostic.end = Some(Position::at(input, span.1));
        out.push(Refusal {
            diagnostic: Box::new(diagnostic),
            span: Some(*span),
        });
    }
    out
}

/// `r` with its suggestion's edits of `input` keeping every comment they
/// replace ([`super::trivia::keep_comments`]).
fn kept(input: &str, mut r: Refusal) -> Refusal {
    r.diagnostic.keep_comments(input);
    r
}

/// The file and each declaration's name span, in source order.
fn structural(
    input: &str,
    unique: UniqueTarget<'_>,
) -> std::result::Result<(SourceFile, Vec<DeclName>), Refused> {
    LineIndex::scope(input, || structural_scoped(input, unique))
}

fn structural_scoped(
    input: &str,
    unique: UniqueTarget<'_>,
) -> std::result::Result<(SourceFile, Vec<DeclName>), Refused> {
    // The generated parser recurses once per level of nesting, on whatever
    // stack it runs on: it gets the room the source's nesting needs.
    let room = crate::query::depth::nesting(input)
        .saturating_mul(crate::query::depth::GRAMMAR_BYTES_PER_LEVEL);
    let pairs = crate::stack::with_room(room, || QueryParser::parse(Rule::query_file, input))
        .map_err(|error| Refused::Grammar(kept(input, grammar_error(input, error))))?;
    let file = pairs.into_iter().next().expect("grammar: one query_file");
    let outer_ends = TOKEN_ENDS.with(|ends| std::mem::take(&mut *ends.borrow_mut()));
    // The habit pass reparses inside a parse: each parse records its own.
    let outer = RECOVERED.with(|r| std::mem::take(&mut *r.borrow_mut()));
    let outer_respellings = RESPELLINGS.with(|r| std::mem::take(&mut *r.borrow_mut()));
    // The builder reads one spelling of each lexical form: the source with
    // its keywords lowercased and `<>` written `!=` parses to the same
    // pairs at the same offsets.
    let normalized = lexical_respellings(input, &file);
    let keep = |r: Refusal| kept(input, r);
    let built = if normalized == input {
        build_file(input, file, unique)
    } else {
        let pairs =
            crate::stack::with_room(room, || QueryParser::parse(Rule::query_file, &normalized))
                .map_err(|error| Refused::Grammar(kept(input, grammar_error(input, error))))?;
        let file = pairs.into_iter().next().expect("grammar: one query_file");
        LineIndex::scope(&normalized, || build_file(&normalized, file, unique))
    };
    RESPELLINGS.with(|r| *r.borrow_mut() = outer_respellings);
    let mut refusals = RECOVERED.with(|r| std::mem::replace(&mut *r.borrow_mut(), outer));
    TOKEN_ENDS.with(|ends| *ends.borrow_mut() = outer_ends);
    match built {
        Ok((mut file, names)) if refusals.is_empty() => {
            // The tree's text is the source as written, which the
            // refusals' edits apply to.
            file.source = SourceText(input.into());
            Ok((file, names))
        }
        built => {
            refusals.extend(built.err());
            // A second spelling inside another one's construct is no refusal
            // of its own: the outer fix prints the construct from the tree,
            // in GQ's spelling (`Upper($p.name) || '!'` is fixed whole to
            // `concat(upper($p.name), "!")`).
            let second: Vec<(usize, usize)> = refusals
                .iter()
                .filter(|r| r.diagnostic.code.as_str() == "Q014")
                .filter_map(|r| r.span)
                .collect();
            refusals.retain(|r| {
                r.diagnostic.code.as_str() != "Q014"
                    || !r.span.is_some_and(|(s, e)| {
                        second
                            .iter()
                            .any(|&(os, oe)| os <= s && e <= oe && (os, oe) != (s, e))
                    })
            });
            refusals.sort_by_key(|r| r.span.map_or(0, |(start, _)| start));
            Err(Refused::Builder(refusals.into_iter().map(keep).collect()))
        }
    }
}

/// The tree of a source the grammar accepted, recording the refusal of each
/// setting, statement and declaration and going on.
fn build_file(
    input: &str,
    file: Pair<Rule>,
    unique: UniqueTarget<'_>,
) -> R<(SourceFile, Vec<DeclName>)> {
    let mut settings = Vec::new();
    let mut decls = Vec::new();
    let mut names = Vec::new();
    let mut statement: Option<Body> = None;
    for inner in file.into_inner() {
        match inner.as_rule() {
            Rule::setting_stmt => {
                settings.extend(recovered(parse_setting_stmt(inner).map_err(Refusal::from)))
            }
            Rule::branch_stmt => {
                statement = Some(Body::Statement(Box::new(StatementBody(FileBody::Branch(
                    parse_branch_stmt(inner)?,
                )))))
            }
            Rule::commit_stmt => {
                statement = Some(Body::Statement(Box::new(StatementBody(FileBody::Commit(
                    parse_commit_stmt(inner)?,
                )))))
            }
            Rule::load_stmt => {
                statement = Some(Body::Statement(Box::new(StatementBody(FileBody::Load(
                    parse_load_stmt(inner)?,
                )))))
            }
            Rule::show_stmt => {
                statement = Some(Body::Statement(Box::new(StatementBody(FileBody::Show(
                    parse_setting_target(inner)?,
                )))))
            }
            Rule::explain_stmt => {
                let wrapped = inner
                    .into_inner()
                    .find(|p| matches!(p.as_rule(), Rule::query_decl | Rule::load_stmt))
                    .expect("grammar: explain_stmt wraps one declaration or load");
                statement = Some(match wrapped.as_rule() {
                    Rule::load_stmt => Body::Statement(Box::new(StatementBody(
                        FileBody::ExplainLoad(parse_load_stmt(wrapped)?),
                    ))),
                    _ => {
                        if let Some(name) = wrapped
                            .clone()
                            .into_inner()
                            .find(|p| p.as_rule() == Rule::ident)
                        {
                            names.push((name.as_str().to_string(), span_of(&name)));
                        }
                        Body::Explain {
                            before: Vec::new(),
                            decl: Box::new(decl(wrapped, unique)?),
                        }
                    }
                });
            }
            Rule::statement_trailer => {
                recovered::<()>(Err(diagnostic_at(
                    Q004,
                    "a statement stands alone in its file",
                    &inner,
                )
                .into()));
            }
            Rule::missing_param_list => {
                let name = inner
                    .clone()
                    .into_inner()
                    .find(|p| p.as_rule() == Rule::ident)
                    .expect("grammar: missing_param_list holds an ident");
                let byte = name.as_span().end();
                let mut refused = refusal(
                    input,
                    Q002,
                    "expected `(`: a query declares its parameters even when it has none",
                    (inner.as_span().start(), byte),
                    vec![edit(byte, byte, "()")],
                    MACHINE,
                );
                // The position is where the list is missing.
                refused.diagnostic.position = Some(Position::at(input, byte));
                return Err(refused);
            }
            Rule::declaration => {
                let d = inner.into_inner().next().expect("grammar: one declaration");
                match d.as_rule() {
                    Rule::query_decl => {
                        let name = d
                            .clone()
                            .into_inner()
                            .find(|p| p.as_rule() == Rule::ident)
                            .expect("grammar: query_decl names itself");
                        names.push((name.as_str().to_string(), span_of(&name)));
                        decls.extend(recovered(decl(d, unique)))
                    }
                    Rule::mutation_decl => {
                        recovered::<()>(Err(declaration_keyword(input, d, "mutation")));
                    }
                    Rule::view_decl => {
                        recovered::<()>(Err(declaration_keyword(input, d, "view")));
                    }
                    other => unreachable!("grammar: declaration holds no {other:?}"),
                }
            }
            _ => {}
        }
    }
    Ok((
        SourceFile {
            settings,
            source: SourceText(input.into()),
            body: match statement {
                // The declarations before `explain` are the source unit its
                // read's calls resolve in.
                Some(Body::Explain { decl, .. }) => Body::Explain {
                    before: decls,
                    decl,
                },
                Some(statement) => statement,
                None => Body::Decls(decls),
            },
        },
        names,
    ))
}

/// The constructs an element of `match { … }` may be.
const ELEMENT: &str =
    "an element (a binding `$x: Type`, a triple `$a edge $b`, `let`, `from` or `optional { }`)";

/// The construct a grammar rule stands for, as a parse error names it.
fn construct_name(rule: Rule) -> Option<&'static str> {
    use Rule as X;
    Some(match rule {
        X::EOI => "the end of the source",
        X::declaration | X::query_decl | X::kw_query => "a declaration `query name(…) { … }`",
        X::param_list => "a parameter list `($name: Type, …)`",
        X::param | X::variable => "a variable `$name`",
        X::type_ref | X::base_type | X::list_type | X::vector_type => PARAM_TYPE,
        X::annotation | X::annotation_name => "an annotation `@name(…)`",
        X::read_body | X::match_clause | X::kw_match => "`match { … }`",
        X::where_rec | X::kw_where => "`where <expression>`",
        X::return_clause | X::kw_return => "`return { … }`",
        X::projection => "a return item",
        X::kw_as | X::alias => "`as <alias>`",
        X::order_clause | X::kw_order => "`order { … }`",
        X::ordering => "an order key",
        X::order_dir => "`asc` or `desc`",
        X::limit_clause | X::kw_limit => "`limit <n>`",
        X::elements
        | X::element
        | X::block_body
        | X::let_clause
        | X::from_clause
        | X::binding
        | X::traversal
        | X::optional_block => ELEMENT,
        X::relation_expr | X::inline_read => {
            "a relation (`{ match { … } return { … } }`, a call or `$r`)"
        }
        X::mutation_body | X::write_group | X::mutation_stmt => {
            "a statement (`insert T { … }`, `update $x set { … }` or `delete $x`)"
        }
        X::insert_stmt | X::kw_insert => "`insert T { … }`",
        X::update_stmt | X::kw_update => "`update $x set { … }`",
        X::delete_stmt | X::kw_delete => "`delete $x`",
        X::kw_set => "`set { … }`",
        X::assignments | X::assignment => "an assignment `property: value`",
        X::prop_match_list | X::prop_match => "a property match `property: value`",
        X::type_name => "a type name (`Person`)",
        X::ident | X::expr_ident | X::edge_ident => "a name",
        X::edge_sel | X::undirected_edge | X::edge_alternation => "an edge name",
        X::traversal_bounds => "hop bounds `{m,n}`",
        X::expr
        | X::or_expr
        | X::and_expr
        | X::not_expr
        | X::comparison
        | X::sum
        | X::product
        | X::unary
        | X::operand
        | X::literal
        | X::call
        | X::prop_access
        | X::block_value
        | X::agg_distinct
        | X::positional
        | X::string_lit
        | X::integer
        | X::float_lit
        | X::bool_lit
        | X::list_lit
        | X::list_elem
        | X::value_list
        | X::list_item
        | X::neg_number
        | X::meta_field => "an expression",
        X::call_args | X::call_option => "a call argument or `name: value` option",
        X::comp_op | X::null_test | X::kw_in | X::kw_is => "a comparison",
        X::sum_op | X::product_op => "an operator",
        X::kw_and | X::kw_or | X::kw_not => "`and`, `or` or `not`",
        X::kw_distinct => "`distinct`",
        X::setting_stmt => "a settings line",
        X::as_commit_clause | X::as_unattached_clause => "`as commit` or `as unattached branch`",
        _ => return None,
    })
}

/// A source the grammar refuses with no recognizer: a parse error naming the
/// constructs expected there and the token found.
fn grammar_error(input: &str, err: pest::error::Error<Rule>) -> Refusal {
    let byte = match err.location {
        InputLocation::Pos(pos) => pos,
        InputLocation::Span((start, _)) => start,
    };
    let mut names: Vec<&'static str> = Vec::new();
    if let ErrorVariant::ParsingError { positives, .. } = &err.variant {
        for rule in positives {
            if let Some(n) = construct_name(*rule) {
                if !names.contains(&n) {
                    names.push(n);
                }
            }
        }
    }
    let found = token_at(input, byte);
    // After an expression the ladder offers every operator; name the two
    // constructs the reader can act on.
    if names.contains(&ELEMENT) && names.len() > 2 {
        names = vec!["an operator that continues the expression", ELEMENT];
    }
    let expected = match names.len() {
        0 => String::new(),
        1 => format!("expected {}", names[0]),
        _ => {
            let (last, rest) = names.split_last().unwrap();
            format!("expected {} or {}", rest.join(", "), last)
        }
    };
    let mut message = match (expected.is_empty(), found) {
        (true, Some(t)) => format!("`{t}` is not GQ here"),
        (true, None) => "the source ends early".to_string(),
        (false, Some(t)) => format!("{expected}; found `{t}`"),
        (false, None) => format!("{expected}; the source ends here"),
    };
    // An unknown parameter type is an unknown name: the scalar types
    // nearest it.
    if names == [PARAM_TYPE]
        && let Some(t) = found.filter(|t| t.starts_with(|c: char| c.is_ascii_alphabetic()))
    {
        message.push_str(&crate::query::check::nearest::listing(
            t,
            crate::query::check::nearest::scalar_types(),
        ));
    }
    let mut d = QueryDiagnostic::parse(Q001, message, Some(Position::at(input, byte)));
    if let Some(t) = found {
        d.end = Some(Position::at(input, byte + t.len()));
    }
    d.into()
}

/// The construct a parameter's type stands for.
const PARAM_TYPE: &str = "a parameter type (`String`, `I64`, `[String]`, `Vector(3)`, …)";

/// The token at `byte`, for a message.
fn token_at(input: &str, byte: usize) -> Option<&str> {
    let rest = input.get(byte..)?;
    let first = rest.chars().next()?;
    let len = if first.is_ascii_alphanumeric() || first == '_' || first == '$' || first == '@' {
        1 + rest[first.len_utf8()..]
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len() - first.len_utf8())
    } else {
        let two = rest.get(..2).unwrap_or("");
        if ["<>", "==", "&&", "||", "!=", ">=", "<=", "->", "<-", "=~"].contains(&two) {
            2
        } else {
            first.len_utf8()
        }
    };
    Some(&rest[..len.min(rest.len())])
}

/// `mutation name(…) { … }` and `view name(…) { … }`: a parse error with
/// `query` as the fix, as a machine-applicable edit of the keyword.
fn declaration_keyword(input: &str, d: Pair<Rule>, word: &str) -> Refusal {
    let keyword = d
        .clone()
        .into_inner()
        .next()
        .expect("grammar: the declaration opens with its keyword");
    let (s, e) = span_of(&keyword);
    let message = if word == "view" {
        "`view` is not a declaration keyword: a named read is a `query`, and `from name(…)` draws its rows"
    } else {
        "`mutation` is not a declaration keyword: a write is a `query` whose body ends in statements"
    };
    refusal(
        input,
        Q009,
        message,
        (s, e),
        vec![edit(s, e, "query")],
        MACHINE,
    )
}

/// Collect the facts a declaration's fixes need.
fn collect_ctx(pair: &Pair<Rule>) -> Ctx {
    let mut ctx = Ctx::default();
    for p in pair.clone().into_inner().flatten() {
        match p.as_rule() {
            Rule::binding | Rule::binding_brace_filter | Rule::binding_paren_rec => {
                let mut inner = p.clone().into_inner();
                let v = inner.next().map(|v| v.as_str()[1..].to_string());
                let t = inner.find_map(|t| match t.as_rule() {
                    Rule::type_name => Some(t.as_str().to_string()),
                    Rule::binding_paren_head => {
                        t.into_inner().next().map(|tn| tn.as_str().to_string())
                    }
                    _ => None,
                });
                // `$_` binds nothing a fix may name (a recovery placeholder).
                if let (Some(v), Some(t)) = (v, t)
                    && v != "_"
                {
                    ctx.bindings.push((v, t));
                }
            }
            Rule::variable => {
                ctx.vars.insert(p.as_str()[1..].to_string());
            }
            // A name declared in another spelling, as its fix writes it.
            Rule::bare_alias_rec => {
                ctx.vars.insert(p.as_str().to_string());
            }
            Rule::alias_string_rec => {
                ctx.vars.insert(string_alias_name(p.as_str()));
            }
            Rule::sql_alias_rec => {
                if let Some(name) = p.clone().into_inner().next() {
                    ctx.vars.insert(name.as_str().to_string());
                }
            }
            _ => {}
        }
    }
    ctx
}

fn decl(pair: Pair<Rule>, unique: UniqueTarget<'_>) -> R<Decl> {
    let input = input_of(&pair);
    let decl_span = (pair.as_span().start(), pair.as_span().end());
    let ctx = collect_ctx(&pair);
    with_ctx(|c| *c = ctx);
    let mut name = None;
    let mut name_at = None;
    let mut params = Vec::new();
    let mut annotations = Vec::new();
    let mut write_clause = None;
    let mut body = None;
    for item in pair.into_inner() {
        match item.as_rule() {
            Rule::kw_query => {}
            Rule::ident => {
                name_at = Some(source_span(&item));
                name = Some(item.as_str().to_string())
            }
            Rule::param_list => {
                for p in item.into_inner() {
                    params.extend(recovered(param(p)));
                }
            }
            Rule::annotation => annotations.extend(recovered(annotation(item))),
            Rule::as_commit_clause | Rule::as_unattached_clause => write_clause = Some(item),
            Rule::read_body => body = Some(DeclBody::Read(read_body(item)?)),
            Rule::swapped_read_rec => {
                let input = input_of(&item);
                let ret = item.clone().into_inner().next().unwrap();
                let mat = item.clone().into_inner().nth(1).unwrap();
                let (rs, _) = span_of(&ret);
                let (_, me) = span_of(&mat);
                return Err(refusal(
                    input,
                    Q020,
                    "a read is `match { … }`, then `return { … }`, then `order` and `limit`",
                    (rs, me),
                    vec![edit(
                        rs,
                        me,
                        format!("{}\n  {}", token_text(&mat).trim(), token_text(&ret).trim()),
                    )],
                    MACHINE,
                ));
            }
            Rule::mutation_body => body = Some(DeclBody::Write(write_body(item, unique)?)),
            other => unreachable!("grammar: query_decl holds no {other:?}"),
        }
    }
    let name = name.expect("grammar: query_decl names itself");
    let body = body.expect("grammar: query_decl has a body");
    let write_mode = match write_clause {
        None => MutationWriteMode::Publish,
        Some(clause) => {
            if matches!(body, DeclBody::Read(_)) {
                let spelled = match clause.as_rule() {
                    Rule::as_commit_clause => "as commit",
                    _ => "as unattached branch",
                };
                // The kind is in the parse tree, so this is a parse error
                // (section 5); the fix deletes the clause.
                let (s, e) = span_of(&clause);
                let (_, e2) = with_trailing_ws(input, s, e);
                return Err(refusal(
                    input,
                    Q011,
                    format!(
                        "`{spelled}` applies to a write; the body of `{name}` ends in `return`, so it is a read with no statement to commit"
                    ),
                    (s, e),
                    vec![edit(s, e2, "")],
                    MACHINE,
                ));
            }
            match clause.as_rule() {
                Rule::as_commit_clause => MutationWriteMode::AsCommit,
                _ => MutationWriteMode::Unattached {
                    base: parse_unattached_base(clause)?,
                },
            }
        }
    };
    Ok(Decl {
        name,
        at: name_at.unwrap_or_default(),
        params,
        annotations,
        write_mode,
        body,
        respellings: {
            // `||` runs are refused (`Q014`); `case` stays a lint finding.
            let mut found = respellings_within(decl_span);
            found.0.retain(|r| {
                if r.code == "L213" {
                    recovered::<()>(Err(second_spelling(
                        r.code,
                        input,
                        (r.start, r.end),
                        r.fix.clone(),
                    )));
                    return false;
                }
                true
            });
            found
        },
    })
}

fn param(pair: Pair<Rule>) -> R<Param> {
    let input = input_of(&pair);
    if pair.as_rule() == Rule::param_untyped_rec {
        let (s, e) = span_of(&pair);
        return Err(refusal(
            input,
            Q005,
            format!(
                "the parameter `{}` has no type; a parameter is `$name: Type`",
                pair.as_str()
            ),
            (s, e),
            vec![edit(e, e, ": String")],
            REVIEW,
        ));
    }
    let mut inner = pair.into_inner();
    let var = inner.next().unwrap().as_str();
    let name = var[1..].to_string();
    let type_ref = inner.next().unwrap();
    let nullable = type_ref.as_str().trim_end().ends_with('?');
    let core = type_ref.into_inner().next().unwrap();
    let type_name = match core.as_rule() {
        Rule::base_type => core.as_str().to_string(),
        Rule::list_type => format!(
            "[{}]",
            token_text(&core.into_inner().next().unwrap()).trim()
        ),
        Rule::vector_type => format!("Vector({})", core.into_inner().next().unwrap().as_str()),
        other => unreachable!("grammar: type_ref holds no {other:?}"),
    };
    let default = match inner.next() {
        None => None,
        Some(d) => {
            let mut negative = false;
            let mut value = None;
            for part in d.into_inner() {
                match part.as_rule() {
                    Rule::neg_sign => negative = true,
                    _ => value = Some(literal(part)?),
                }
            }
            Some(ParamDefault {
                negative,
                value: value.expect("grammar: param_default holds a literal"),
            })
        }
    };
    Ok(Param {
        name,
        type_name,
        nullable,
        default,
    })
}

/// An annotation is parsed whatever its name; the type checker decides
/// which names are read (`T80`), so a later typed annotation is additive.
fn annotation(pair: Pair<Rule>) -> R<Annotation> {
    let input = input_of(&pair);
    let whole = span_of(&pair);
    let mut inner = pair.clone().into_inner();
    let name = inner.next().unwrap().as_str()[1..].to_string();
    let text = pair.as_str();
    let mut args = Vec::new();
    for arg in inner {
        if arg.as_rule() == Rule::empty_args_rec {
            let (start, end) = span_of(&arg);
            return Err(refusal(
                input,
                Q012,
                format!("`@{name}()`: an annotation without arguments takes no parentheses"),
                whole,
                vec![edit(start, end, "")],
                MACHINE,
            ));
        }
        let a = arg.into_inner().next().unwrap();
        args.push(match a.as_rule() {
            Rule::annotation_kwarg => {
                let mut kv = a.into_inner();
                let key = kv.next().unwrap().as_str().to_string();
                AnnotationArg::Named(key, annotation_value(kv.next().unwrap())?)
            }
            Rule::annotation_eq_rec => {
                let mut kv = a.clone().into_inner();
                let key = kv.next().unwrap();
                let value = kv.next().unwrap();
                let (_, ke) = span_of(&key);
                let (vs, _) = span_of(&value);
                return Err(refusal(
                    input,
                    Q023,
                    "a named argument is written `name: value`, as in calls and schemas; `=` is comparison and `let`'s binder",
                    whole,
                    vec![edit(ke, vs, ": ")],
                    MACHINE,
                ));
            }
            _ => AnnotationArg::Positional(annotation_value(a)?),
        });
    }
    let (start, end) = with_trailing_ws(input, whole.0, whole.1);
    Ok(Annotation {
        name,
        args: text.contains('(').then_some(args),
        at: SourceSpan {
            position: Position::at(input, whole.0),
            ..SourceSpan::of(input, start, end)
        },
    })
}

fn annotation_value(pair: Pair<Rule>) -> R<AnnotationValue> {
    let v = pair.into_inner().next().unwrap();
    Ok(match v.as_rule() {
        Rule::literal => AnnotationValue::Literal(literal(v)?),
        Rule::variable => AnnotationValue::Variable(v.as_str()[1..].to_string()),
        Rule::meta_field => AnnotationValue::MetaField(v.as_str()[1..].to_string()),
        _ => AnnotationValue::Ident(v.as_str().to_string()),
    })
}

fn read_body(pair: Pair<Rule>) -> R<ReadBody> {
    // The bare-name `order` keys of this read (a reserved word among them),
    // from its tree; an inline
    // read keeps its own and restores the enclosing read's.
    let keys: Vec<(String, (usize, usize))> = pair
        .clone()
        .into_inner()
        .filter(|s| s.as_rule() == Rule::order_clause)
        .flat_map(|s| s.into_inner())
        .filter(|o| o.as_rule() == Rule::ordering)
        .filter_map(|o| o.into_inner().next())
        .filter_map(|key| {
            lone(&key, Rule::bare_name_rec).or_else(|| lone(&key, Rule::reserved_property))
        })
        .map(|name| (name.as_str().to_string(), span_of(&name)))
        .collect();
    let outer = with_ctx(|c| std::mem::replace(&mut c.order_aliases, keys));
    let built = read_body_built(pair);
    with_ctx(|c| c.order_aliases = outer);
    built
}

fn read_body_built(pair: Pair<Rule>) -> R<ReadBody> {
    let input = input_of(&pair);
    let mut body = ReadBody {
        pattern: Box::default(),
        distinct: false,
        projections: Vec::new(),
        order: Vec::new(),
        limit: None,
        spans: Default::default(),
    };
    let mut seen_return = false;
    let mut match_end = 0;
    let mut tail: Vec<Pair<Rule>> = Vec::new();
    let sections: Vec<Pair<Rule>> = pair.clone().into_inner().collect();
    let where_recs: Vec<Pair<Rule>> = sections
        .iter()
        .filter(|p| p.as_rule() == Rule::where_rec)
        .cloned()
        .collect();
    for section in sections {
        match section.as_rule() {
            Rule::match_clause => {
                let end = where_recs
                    .last()
                    .map_or(section.as_span().end(), |w| w.as_span().end());
                match_end = input[..end].trim_end().len();
                let (s, e) = span_of(&section);
                let open = s + input[s..e].find('{').unwrap_or(0) + 1;
                let close = s + input[s..e].rfind('}').unwrap_or(e - s);
                body.spans.match_inner = Some(SourceSpan::of(input, open, close));
                // A refusal of the `match` as a whole (its elements' shape)
                // leaves the clauses after it to be checked.
                body.pattern =
                    Box::new(recovered(match_pattern(&section, &where_recs)).unwrap_or_default());
            }
            // Refused with the `match` it follows.
            Rule::where_rec => {}
            Rule::with_after_rec => {
                return Err(refusal_note(
                    input,
                    Q014,
                    "`with` is Cypher's; an intermediate result is drawn with `from { match { … } return { … } }`, and a test after it filters its rows",
                    span_of(&section),
                    "match { …, from { match { … } return { … } }, <test> } return { … }",
                ));
            }
            Rule::match_nobrace_rec => return Err(match_nobrace(&section)),
            Rule::retrieve_rec => {
                return Err(refusal_note(
                    input,
                    Q020,
                    "`retrieve` was withdrawn: a ranking is a relation function drawn with `from`",
                    span_of(&section),
                    "match { let $pop = { match { … } return { $d } }, from nearest($pop, $d.embedding, $q, k: 10) as $distance }",
                ));
            }
            Rule::return_clause => {
                seen_return = true;
                // A refusal of the `return` as a whole leaves `order` and
                // `limit` to be checked.
                recovered((|| -> R<()> {
                    missing_commas(&section, "return items")?;
                    let mut distinct_items = Vec::new();
                    let return_span = span_of(&section);
                    let mut keyword_end = 0;
                    for p in section.into_inner() {
                        match p.as_rule() {
                            Rule::kw_return => keyword_end = p.as_span().end(),
                            Rule::kw_distinct => {
                                body.distinct = true;
                                keyword_end = p.as_span().end();
                            }
                            Rule::missing_comma_rec => {}
                            Rule::projection => {
                                if let Some(item) = p
                                    .clone()
                                    .into_inner()
                                    .find(|i| i.as_rule() == Rule::distinct_item_rec)
                                {
                                    distinct_items.push(item);
                                } else if distinct_items.is_empty() {
                                    if let Some(e) =
                                        p.clone().into_inner().find(|i| i.as_rule() == Rule::expr)
                                    {
                                        body.spans.items.push(source_span(&e));
                                    }
                                    body.spans.projections.push(source_span(&p));
                                    body.projections.extend(recovered(projection(p)));
                                }
                            }
                            _ => {}
                        }
                    }
                    if !distinct_items.is_empty() {
                        let mut edits: Vec<TextEdit> = distinct_items
                            .iter()
                            .map(|item| {
                                let kw = item.clone().into_inner().next().unwrap();
                                let (s, e) = with_trailing_ws(
                                    input,
                                    kw.as_span().start(),
                                    kw.as_span().end(),
                                );
                                edit(s, e, "")
                            })
                            .collect();
                        if !body.distinct {
                            edits.push(edit(keyword_end, keyword_end, " distinct"));
                        }
                        return Err(refusal(
                            input,
                            Q014,
                            "`distinct` belongs to the `return`, not to an item: `return distinct { … }`",
                            return_span,
                            edits,
                            MACHINE,
                        ));
                    }
                    Ok(())
                })());
            }
            Rule::return_nobrace_rec => {
                let mut kw_end = 0;
                for p in section.clone().into_inner() {
                    if matches!(p.as_rule(), Rule::kw_return | Rule::kw_distinct) {
                        kw_end = p.as_span().end();
                    }
                }
                let (s, e) = span_of(&section);
                let e = input[..e]
                    .trim_end_matches([' ', '\t', '\r', '\n', ','])
                    .len()
                    .max(kw_end);
                seen_return = true;
                recovered::<()>(Err(refusal(
                    input,
                    Q020,
                    "`return` takes its items in braces",
                    (s, e),
                    vec![edit(kw_end, kw_end, " {"), edit(e, e, " }")],
                    MACHINE,
                )));
            }
            _ => tail.push(section),
        }
    }
    if !seen_return {
        let var = first_binding();
        let span = span_of(&pair);
        return Err(match var {
            Some(v) => refusal(
                input,
                Q020,
                "a read ends in `return { … }`; a body that writes ends in statements",
                span,
                vec![edit(match_end, match_end, format!("\n  return {{ ${v} }}"))],
                REVIEW,
            ),
            None => refusal_note(
                input,
                Q020,
                "a read ends in `return { … }`; a body that writes ends in statements",
                span,
                "return { <items> }",
            ),
        });
    }
    read_tail(input, &mut body, tail)?;
    Ok(body)
}

/// `order` then `limit`, each at most once; the recognised tails refused.
fn read_tail(input: &str, body: &mut ReadBody, tail: Vec<Pair<Rule>>) -> R<()> {
    let mut order_pair: Option<Pair<Rule>> = None;
    let mut limit_pair: Option<Pair<Rule>> = None;
    for section in tail {
        let span = span_of(&section);
        match section.as_rule() {
            Rule::order_clause => {
                missing_commas(&section, "order keys")?;
                if let Some(l) = &limit_pair {
                    let (ls, le) = span_of(l);
                    return Err(refusal(
                        input,
                        Q020,
                        "`order` comes before `limit`",
                        (ls, span.1),
                        vec![edit(
                            ls,
                            span.1,
                            format!("{}\n  {}", section.as_str(), &input[ls..le]),
                        )],
                        MACHINE,
                    ));
                }
                if order_pair.is_some() {
                    return Err(refusal_note(
                        input,
                        Q020,
                        "a read has one `order`; list every key in it",
                        span,
                        "order { <key>, <key> }",
                    ));
                }
                for o in section.clone().into_inner() {
                    if o.as_rule() == Rule::ordering {
                        body.spans.order.push(source_span(&o));
                        // `$x as $x` names the variable's own column: a
                        // key `$x` reads the variable, as without the alias.
                        let aliases: Vec<String> = body
                            .projections
                            .iter()
                            .filter_map(|p| p.alias.clone())
                            .filter(|a| {
                                !body
                                    .projections
                                    .iter()
                                    .any(|p| p.expr == Expr::Variable(a.clone()))
                            })
                            .collect();
                        body.order.extend(recovered(ordering(o, &aliases)));
                    }
                }
                order_pair = Some(section);
            }
            Rule::limit_clause => {
                if limit_pair.is_some() {
                    return Err(refusal_note(
                        input,
                        Q020,
                        "a read has one `limit`",
                        span,
                        "limit <n>",
                    ));
                }
                let value = section
                    .clone()
                    .into_inner()
                    .find(|p| p.as_rule() != Rule::kw_limit)
                    .unwrap();
                body.spans.limit = Some(source_span(&value));
                body.limit = Some(match value.as_rule() {
                    Rule::variable => Limit::Param(value.as_str()[1..].to_string()),
                    _ => Limit::Literal(value.as_str().parse::<u64>().map_err(|e| {
                        Refusal::from(diagnostic_at(Q005, format!("invalid limit: {e}"), &value))
                    })?),
                });
                limit_pair = Some(section);
            }
            Rule::limit_neg_rec => {
                return Err(refusal_note(
                    input,
                    Q020,
                    "a limit is a non-negative integer or a parameter",
                    span,
                    "limit <n>",
                ));
            }
            Rule::order_by_rec => {
                let keys: Vec<&str> = section
                    .clone()
                    .into_inner()
                    .filter(|p| p.as_rule() == Rule::ordering)
                    .map(|p| token_text(&p).trim())
                    .collect();
                return Err(refusal(
                    input,
                    Q014,
                    "`order by` is SQL's; GQ writes the keys in braces, `order { … }`",
                    span,
                    vec![edit(
                        span.0,
                        span.1,
                        format!("order {{ {} }}", keys.join(", ")),
                    )],
                    MACHINE,
                ));
            }
            Rule::offset_rec => {
                let (s, e) = with_trailing_ws(input, span.0, span.1);
                return Err(refusal(
                    input,
                    Q015,
                    format!(
                        "`{}` is paging, which this release does not support yet; it has `limit` only",
                        section
                            .as_str()
                            .split_whitespace()
                            .next()
                            .unwrap_or("offset")
                    ),
                    span,
                    vec![edit(s, e, "")],
                    REVIEW,
                ));
            }
            Rule::group_by_rec => {
                let (s, e) = with_trailing_ws(input, span.0, span.1);
                return Err(refusal(
                    input,
                    Q014,
                    "`group by` is SQL's; a `return` with an aggregate groups by its other items",
                    span,
                    vec![edit(s, e, "")],
                    MACHINE,
                ));
            }
            Rule::having_rec => {
                return Err(refusal_note(
                    input,
                    Q014,
                    "`having` is SQL's; a grouped result is filtered by drawing it with `from` and filtering its rows",
                    span,
                    "match { from { match { … } return { $c, count($p) as $n } }, $n > 3 } return { … }",
                ));
            }
            other => unreachable!("grammar: read_tail holds no {other:?}"),
        }
    }
    Ok(())
}

/// `Q026` for an alias written bare after `as`: a name the query binds is
/// written `$n` where it is declared, the result column keeping the bare
/// name.
fn bare_alias(name: &Pair<Rule>) -> Refusal {
    let input = input_of(name);
    let (s, e) = span_of(name);
    refusal(
        input,
        Q026,
        format!(
            "an alias is written `${0}`, as every name the query binds is; the result column is still `{0}`",
            name.as_str()
        ),
        (s, e),
        vec![edit(s, s, "$")],
        MACHINE,
    )
}

fn ordering(pair: Pair<Rule>, aliases: &[String]) -> R<Ordering> {
    let input = input_of(&pair);
    let first = pair.clone().into_inner().next().unwrap();
    if first.as_rule() == Rule::dir_first_rec {
        let mut parts = first.clone().into_inner();
        let dir = parts.next().unwrap();
        let key = parts.next().unwrap();
        let span = span_of(&first);
        return Err(refusal(
            input,
            Q014,
            "the direction follows its key: `order { <key> desc }`",
            span,
            vec![edit(
                span.0,
                span.1,
                format!("{} {}", token_text(&key).trim(), dir.as_str()),
            )],
            MACHINE,
        ));
    }
    let mut parts = pair.into_inner();
    let key = parts.next().unwrap();
    // A whole key `$n` naming a return alias reads the alias's column; a
    // bare name is no value, in `order` as anywhere (`Q024`).
    let bare = lone(&key, Rule::bare_name_rec).or_else(|| {
        lone(&key, Rule::reserved_property).filter(|w| !w.as_str().eq_ignore_ascii_case("null"))
    });
    let expr = match (bare, lone(&key, Rule::variable)) {
        (Some(name), _) => {
            let word = name.as_str();
            let (s, e) = span_of(&name);
            let message = format!(
                "`{word}` in `order` is a bare name; a return alias is read as `${word}`, as every name the query binds is"
            );
            // A name the declaration binds anywhere, or a return alias: a
            // return item refused for its alias's spelling is no column, so
            // its alias is known through the names, however it is spelled.
            let known = aliases.iter().any(|a| a == word) || with_ctx(|c| c.vars.contains(word));
            return Err(if known {
                refusal(input, Q024, message, (s, e), vec![edit(s, s, "$")], MACHINE)
            } else {
                refusal_note(input, Q024, message, (s, e), format!("${word}"))
            });
        }
        (None, Some(v)) if aliases.iter().any(|a| *a == v.as_str()[1..]) => {
            Expr::Ident(v.as_str()[1..].to_string())
        }
        _ => expr(key)?,
    };
    let mut descending = None;
    let mut nulls_first = None;
    for part in parts {
        match part.as_rule() {
            Rule::order_dir => descending = Some(part.as_str() == "desc"),
            Rule::nulls_placement => {
                nulls_first = Some(part.into_inner().any(|w| w.as_rule() == Rule::kw_first))
            }
            other => unreachable!("grammar: ordering holds no {other:?}"),
        }
    }
    Ok(Ordering {
        expr,
        descending,
        nulls_first,
    })
}

fn projection(pair: Pair<Rule>) -> R<Projection> {
    let input = input_of(&pair);
    let mut inner = pair.clone().into_inner();
    let first = inner.next().unwrap();
    match first.as_rule() {
        Rule::sql_alias_rec => {
            let mut parts = first.clone().into_inner();
            let name = parts.next().unwrap();
            let value = parts.next().unwrap();
            let span = span_of(&first);
            let sep = if input[name.as_span().end()..value.as_span().start()].contains(':') {
                "GraphQL's `alias: value`"
            } else {
                "SQL's `alias = value`"
            };
            return Err(refusal(
                input,
                Q014,
                format!("{sep} is written `value as $alias` in GQ"),
                span,
                vec![edit(
                    span.0,
                    span.1,
                    format!(
                        "{} as ${}",
                        token_text(&value).trim(),
                        name.as_str().trim_start_matches('$')
                    ),
                )],
                MACHINE,
            ));
        }
        Rule::star_item_rec => {
            let vars: Vec<String> =
                with_ctx(|c| c.bindings.iter().map(|(v, _)| format!("${v}")).collect());
            let span = span_of(&first);
            return Err(if vars.is_empty() {
                refusal_note(
                    input,
                    Q014,
                    "`*` is not GQ: a return lists its items",
                    span,
                    "return { $x }",
                )
            } else {
                refusal(
                    input,
                    Q014,
                    "`*` is not GQ: a return lists its items; returning a node returns its properties",
                    span,
                    vec![edit(span.0, span.1, vars.join(", "))],
                    REVIEW,
                )
            });
        }
        _ => {}
    }
    let e = expr(first)?;
    let mut alias = None;
    for part in inner {
        if part.as_rule() != Rule::alias {
            continue;
        }
        let name = part.clone().into_inner().nth(1).unwrap();
        match name.as_rule() {
            Rule::reserved_alias => {
                let (s, e) = span_of(&name);
                let word = name.as_str();
                let renamed = format!("${word}_");
                let mut edits = vec![edit(s, e, renamed.clone())];
                // The alias's uses as whole `order` keys are renamed too.
                edits.extend(with_ctx(|c| {
                    c.order_aliases
                        .iter()
                        .filter(|(key, _)| key == word)
                        .map(|(_, (ks, ke))| edit(*ks, *ke, renamed.clone()))
                        .collect::<Vec<_>>()
                }));
                return Err(refusal(
                    input,
                    Q005,
                    format!(
                        "`{word}` is one of the six reserved words and cannot be a return alias"
                    ),
                    span_of(&part),
                    edits,
                    REVIEW,
                ));
            }
            Rule::alias_string_rec => {
                let snake = string_alias_name(name.as_str());
                let (s, e) = span_of(&name);
                return Err(refusal(
                    input,
                    Q014,
                    "an alias is a name, not a string",
                    span_of(&part),
                    vec![edit(s, e, format!("${snake}"))],
                    MACHINE,
                ));
            }
            Rule::bare_alias_rec => return Err(bare_alias(&name)),
            _ => alias = Some(name.as_str()[1..].to_string()),
        }
    }
    Ok(Projection { expr: e, alias })
}

/// The name `Q014` writes for a string alias (`as "Full Name"`): the
/// string's text in snake case, led by `_` where it would start with a digit
/// or be empty.
fn string_alias_name(lit: &str) -> String {
    let snake: String = lit[1..lit.len() - 1]
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if snake.starts_with(|c: char| c.is_ascii_digit()) || snake.is_empty() {
        format!("_{snake}")
    } else {
        snake
    }
}

fn check_predicate_targets(input: &str, parts: &[Pair<Rule>], unique: UniqueTarget<'_>) -> R<()> {
    // One edit can move the entire tail. Every target it binds must
    // resolve uniquely without an explicit namespace.
    for statement in parts
        .iter()
        .filter(|p| p.as_rule() == Rule::mutation_stmt)
        .filter_map(|p| p.clone().into_inner().next())
    {
        if matches!(
            statement.as_rule(),
            Rule::where_stmt | Rule::delete_type_rec
        ) && let Some(target) = statement.clone().into_inner().find(|p| match p.as_rule() {
            Rule::load_target => true,
            Rule::type_name => unique.is_some_and(|resolve| !resolve(p.as_str())),
            _ => false,
        }) {
            return Err(refusal_note(
                input,
                Q008,
                format!(
                    "`{}` is not a statement target here: bind the intended node or edge explicitly",
                    target.as_str()
                ),
                span_of(&statement),
                "move any predicate into `match` and bind the target there: `$x: Name` for a node or `$a $x:name $b` for an edge; write `update $x set { … }` or `delete $x`",
            ));
        }
    }
    Ok(())
}

fn write_body(pair: Pair<Rule>, unique: UniqueTarget<'_>) -> R<WriteBody> {
    let input = input_of(&pair);
    let mut groups: Vec<WriteGroup> = Vec::new();
    let mut last_group: Option<Pair<Rule>> = None;
    for part in pair.into_inner() {
        match part.as_rule() {
            Rule::write_group => {
                let parts: Vec<Pair<Rule>> = part.clone().into_inner().collect();
                let selection = parts
                    .iter()
                    .find(|p| matches!(p.as_rule(), Rule::match_clause | Rule::match_nobrace_rec))
                    .cloned();
                let where_recs: Vec<Pair<Rule>> = parts
                    .iter()
                    .filter(|p| p.as_rule() == Rule::where_rec)
                    .cloned()
                    .collect();
                if let Some(m) = selection
                    .as_ref()
                    .filter(|m| m.as_rule() == Rule::match_nobrace_rec)
                {
                    return Err(match_nobrace(m));
                }
                if let Some(bare) = parts
                    .iter()
                    .find(|p| p.as_rule() == Rule::bare_elements_rec)
                {
                    // The `where`s written after the bare elements, if any.
                    let bare_where_recs: Vec<Pair<Rule>> = where_recs
                        .iter()
                        .filter(|w| w.as_span().start() >= bare.as_span().end())
                        .cloned()
                        .collect();
                    let match_where_recs: Vec<Pair<Rule>> = where_recs
                        .iter()
                        .filter(|w| w.as_span().start() < bare.as_span().start())
                        .cloned()
                        .collect();
                    // Cypher's `detach` before a statement is its own refusal.
                    let kids: Vec<Pair<Rule>> = bare.clone().into_inner().collect();
                    if let Some(detach) = kids.iter().find(|k| k.as_rule() == Rule::detach_rec)
                        && kids.iter().all(|k| k.as_rule() == Rule::detach_rec)
                    {
                        return Err(element(detach.clone(), &[]).unwrap_err());
                    }
                    return Err(bare_elements(
                        input,
                        selection.as_ref(),
                        &match_where_recs,
                        bare,
                        &bare_where_recs,
                        None,
                    ));
                }
                let pattern = match &selection {
                    Some(m) => recovered(match_pattern(m, &where_recs)).unwrap_or_default(),
                    None => Pattern::default(),
                };
                let mut statements = Vec::new();
                let mut spans = GroupSpans::default();
                check_predicate_targets(input, &parts, unique)?;
                for p in parts.iter().filter(|p| p.as_rule() == Rule::mutation_stmt) {
                    let s = p.clone().into_inner().next().unwrap();
                    match s.as_rule() {
                        Rule::stmt_var_rec => {
                            let word = s.clone().into_inner().next().unwrap().as_str();
                            return Err(refusal_note(
                                input,
                                Q005,
                                format!(
                                    "`{word}` takes a type (`insert T {{ … }}`) or a bound variable and `set` (`update $x set {{ … }}`)"
                                ),
                                span_of(&s),
                                if word == "insert" {
                                    "insert <Type> { <property>: <value> }"
                                } else {
                                    "update $x set { <property>: <value> }"
                                },
                            ));
                        }
                        Rule::where_stmt => {
                            let tail: Vec<Pair<Rule>> = parts
                                .iter()
                                .filter(|q| q.as_rule() == Rule::mutation_stmt)
                                .skip_while(|q| q.as_span() != p.as_span())
                                .cloned()
                                .collect();
                            return Err(where_statement(
                                s,
                                selection.as_ref(),
                                &tail,
                                !spans.statements.is_empty() || tail.len() > 1,
                                if unique.is_some() { MACHINE } else { REVIEW },
                            ));
                        }
                        _ => {
                            spans.statements.push(source_span(p));
                            statements.extend(recovered(statement(p.clone())));
                        }
                    }
                }
                groups.push(WriteGroup {
                    pattern,
                    statements,
                    spans,
                });
                last_group = Some(part);
            }
            Rule::trailing_match_rec => {
                let group = last_group
                    .clone()
                    .expect("grammar: a write group precedes its trailer");
                let gparts: Vec<Pair<Rule>> = group.clone().into_inner().collect();
                let first_stmt = gparts
                    .iter()
                    .find(|p| p.as_rule() == Rule::mutation_stmt)
                    .expect("grammar: a write group holds a statement");
                let message = "a group's `match { … }` comes before its statements";
                let (ts, te) = (part.as_span().start(), tend(input, &part));
                if gparts.iter().any(|p| p.as_rule() == Rule::match_clause) {
                    return Err(refusal_note(
                        input,
                        Q013,
                        message,
                        (ts, te),
                        "match { … }  <statements>",
                    ));
                }
                let before = input[..ts].trim_end().len();
                let at = first_stmt.as_span().start();
                return Err(refusal(
                    input,
                    Q013,
                    message,
                    (at, te),
                    vec![
                        edit(before, te, ""),
                        edit(at, at, format!("{}  ", &input[ts..te])),
                    ],
                    MACHINE,
                ));
            }
            Rule::trailing_elements_rec => {
                let group = last_group
                    .clone()
                    .expect("grammar: a write group precedes its trailer");
                let gparts: Vec<Pair<Rule>> = group.clone().into_inner().collect();
                let selection = gparts
                    .iter()
                    .find(|p| p.as_rule() == Rule::match_clause)
                    .cloned();
                let where_recs: Vec<Pair<Rule>> = gparts
                    .iter()
                    .filter(|p| p.as_rule() == Rule::where_rec)
                    .cloned()
                    .collect();
                let first_stmt = gparts
                    .iter()
                    .find(|p| p.as_rule() == Rule::mutation_stmt)
                    .expect("grammar: a write group holds a statement");
                return Err(bare_elements(
                    input,
                    selection.as_ref(),
                    &where_recs,
                    &part,
                    &[],
                    Some(first_stmt.as_span().start()),
                ));
            }
            _ => {}
        }
    }
    Ok(WriteBody { groups })
}

/// `match` with its elements not in braces.
fn match_nobrace(section: &Pair<Rule>) -> Refusal {
    let input = input_of(section);
    let kw = section.clone().into_inner().next().unwrap();
    let (s, e) = span_of(section);
    let e = input[..e].trim_end().len();
    let (_, ke) = span_of(&kw);
    refusal(
        input,
        Q020,
        "`match` takes its elements in braces",
        (s, e),
        vec![edit(ke, ke, " {"), edit(e, e, " }")],
        MACHINE,
    )
}

/// A write group's elements written without `match { }` (before its
/// statements), or after its last statement (`statements_at` is where the
/// group's statements start): the fix writes the group's `match { … }`
/// before its statements, the misplaced elements joined to its list in
/// written order, the expression of a `where` written among them
/// (`match_where_recs`, `bare_where_recs`) a test where it stands.
fn bare_elements(
    input: &str,
    selection: Option<&Pair<Rule>>,
    match_where_recs: &[Pair<Rule>],
    bare: &Pair<Rule>,
    bare_where_recs: &[Pair<Rule>],
    statements_at: Option<usize>,
) -> Refusal {
    let mut pieces = Pieces::default();
    if let Some(m) = selection {
        if let Some(list) = child(m, Rule::elements) {
            pieces.collect(&list);
        }
        for w in children(m, Rule::where_rec) {
            pieces.push_element(where_expr_text(&w));
        }
    }
    for w in match_where_recs {
        pieces.push_element(where_expr_text(w));
    }
    pieces.collect_items(
        bare.clone()
            .into_inner()
            .filter(|p| p.as_rule() == Rule::element),
    );
    for w in bare_where_recs {
        pieces.push_element(where_expr_text(w));
    }
    let rebuilt = pieces.render_match();
    let (bs, be) = span_of(bare);
    let be = bare_where_recs.last().map_or(be, |w| w.as_span().end());
    let be = input[..be].trim_end().len();
    let mut edits = Vec::new();
    match statements_at {
        // Elements after the last statement: removed there, and the group's
        // selection rewritten (or opened) before its statements.
        Some(stmts) => {
            let (ts, _) = span_of(bare);
            let ts = input[..ts].trim_end().len();
            edits.push(edit(ts, be, ""));
            match selection {
                Some(m) => {
                    let end = match_where_recs
                        .last()
                        .map_or(m.as_span().end(), |w| w.as_span().end());
                    let end = input[..end].trim_end().len();
                    edits.push(edit(m.as_span().start(), end, rebuilt));
                }
                None => edits.push(edit(stmts, stmts, format!("{rebuilt}\n  "))),
            }
            refusal(
                input,
                Q013,
                "an element follows a statement; a group's elements are in its `match { … }`, before its statements",
                (stmts, be),
                edits,
                MACHINE,
            )
        }
        None => {
            let start = selection.map_or(bs, |m| m.as_span().start());
            edits.push(edit(start, be, rebuilt));
            refusal(
                input,
                Q013,
                "a write's elements, its tests among them, are written in `match { … }`",
                (start, be),
                edits,
                MACHINE,
            )
        }
    }
}

/// The assignments of a statement, in order.
fn assigns<'i>(p: &Pair<'i, Rule>) -> Vec<Pair<'i, Rule>> {
    p.clone()
        .into_inner()
        .filter(|a| a.as_rule() == Rule::assignments)
        .flat_map(|a| a.into_inner())
        .filter(|a| a.as_rule() == Rule::assignment)
        .collect()
}

/// The `assignments` list of a statement, for its separators.
fn assignments_list<'i>(p: &Pair<'i, Rule>) -> Option<Pair<'i, Rule>> {
    child(p, Rule::assignments)
}

fn assignments_text(pairs: &[Pair<Rule>]) -> String {
    pairs
        .iter()
        .map(|p| token_text(p).trim().trim_end_matches(',').trim())
        .collect::<Vec<_>>()
        .join(", ")
}

fn statement(pair: Pair<Rule>) -> R<Stmt> {
    let input = input_of(&pair);
    let s = pair.into_inner().next().unwrap();
    match s.as_rule() {
        Rule::insert_stmt | Rule::update_stmt if assignments_list(&s).is_some() => {
            missing_commas(&assignments_list(&s).unwrap(), "assignments")?;
            statement_inner(input, s)
        }
        _ => statement_inner(input, s),
    }
}

fn statement_inner(input: &str, s: Pair<Rule>) -> R<Stmt> {
    let span = span_of(&s);
    match s.as_rule() {
        Rule::insert_stmt => {
            let mut inner = s.clone().into_inner();
            let word = inner.next().unwrap().into_inner().next().unwrap();
            let mode = match word.as_rule() {
                Rule::kw_upsert => InsertMode::Upsert,
                Rule::kw_replace => InsertMode::Replace,
                _ => InsertMode::Insert,
            };
            let mut name = inner.next().unwrap();
            let kind = (name.as_rule() == Rule::load_kind).then(|| {
                let kind = statement::target_kind(&name);
                name = inner.next().unwrap();
                kind
            });
            let type_name = name.as_str().to_string();
            let assignments = assignment_list(input, &assigns(&s), None)?;
            Ok(Stmt::Insert {
                mode,
                kind,
                type_name,
                assignments,
            })
        }
        Rule::update_stmt => {
            let var = s
                .clone()
                .into_inner()
                .find(|p| p.as_rule() == Rule::variable)
                .unwrap();
            let assignments = assignment_list(input, &assigns(&s), Some(var.as_str()))?;
            Ok(Stmt::Update {
                variable: var.as_str()[1..].to_string(),
                assignments,
            })
        }
        Rule::delete_stmt => {
            let var = s
                .into_inner()
                .find(|p| p.as_rule() == Rule::variable)
                .unwrap();
            Ok(Stmt::Delete {
                variable: var.as_str()[1..].to_string(),
            })
        }

        Rule::create_rec => {
            let word = s
                .clone()
                .into_inner()
                .next()
                .unwrap()
                .as_str()
                .to_ascii_lowercase();
            let body = s.clone().into_inner().nth(1).unwrap();
            // Cypher's `CREATE` creates; its `MERGE` creates or matches, and
            // its `ON MATCH SET` sets named properties: GQ's `upsert`.
            let stmt = if word == "merge" { "upsert" } else { "insert" };
            let replacement = match body.as_rule() {
                Rule::cypher_node => {
                    let mut ty = None;
                    let mut props = Vec::new();
                    for p in body.into_inner() {
                        match p.as_rule() {
                            Rule::cypher_name => ty = Some(p.as_str().to_string()),
                            Rule::cypher_prop => props.push(token_text(&p).trim().to_string()),
                            _ => {}
                        }
                    }
                    ty.map(|t| format!("{stmt} {t} {{ {} }}", props.join(", ")))
                }
                _ => {
                    let ty = body.as_str();
                    Some(format!(
                        "{stmt} {ty} {{ {} }}",
                        assignments_text(&assigns(&s))
                    ))
                }
            };
            let message = if word == "merge" {
                format!(
                    "`{word}` is Cypher's; GQ's `upsert T {{ … }}` creates the node, or sets the named properties of the one with the same key"
                )
            } else {
                format!("`{word}` is Cypher's; GQ's `insert T {{ … }}` creates the node")
            };
            Err(match replacement {
                Some(r) => refusal(
                    input,
                    Q014,
                    message,
                    span,
                    vec![edit(span.0, span.1, r)],
                    MACHINE,
                ),
                None => refusal_note(
                    input,
                    Q014,
                    message,
                    span,
                    format!("{stmt} <Type> {{ <property>: <value> }}"),
                ),
            })
        }
        Rule::set_rec => {
            let items: Vec<Pair<Rule>> = s
                .clone()
                .into_inner()
                .filter(|p| p.as_rule() == Rule::set_item)
                .collect();
            let mut var = None;
            let mut parts = Vec::new();
            for item in &items {
                let mut kv = item.clone().into_inner();
                let target = kv.next().unwrap();
                let value = kv.next().unwrap();
                let mut tv = target.into_inner();
                let v = tv.next().unwrap().as_str().to_string();
                let prop = tv.next().unwrap().as_str().to_string();
                if var.as_ref().is_some_and(|w| w != &v) {
                    return Err(refusal_note(
                        input,
                        Q014,
                        "Cypher's `set` writes several entities; GQ's `update $x set { … }` writes one",
                        span,
                        "update $x set { <property>: <value> }  update $y set { … }",
                    ));
                }
                var = Some(v);
                parts.push(format!("{prop}: {}", token_text(&value).trim()));
            }
            Err(refusal(
                input,
                Q014,
                "Cypher's `set $x.p = v` is `update $x set { p: v }` in GQ",
                span,
                vec![edit(
                    span.0,
                    span.1,
                    format!("update {} set {{ {} }}", var.unwrap(), parts.join(", ")),
                )],
                MACHINE,
            ))
        }
        Rule::delete_multi_rec => {
            let vars: Vec<String> = s
                .clone()
                .into_inner()
                .filter(|p| p.as_rule() == Rule::variable)
                .map(|p| format!("delete {}", p.as_str()))
                .collect();
            Err(refusal(
                input,
                Q014,
                "`delete` names one bound variable; one statement per entity",
                span,
                vec![edit(span.0, span.1, vars.join("  "))],
                MACHINE,
            ))
        }
        Rule::delete_type_rec => {
            let ty = s.clone().into_inner().nth(1).unwrap().as_str();
            let v = fresh_name(ty);
            Err(refusal(
                input,
                Q008,
                format!(
                    "`delete {ty}` names a type; a statement names a bound variable, and a binding selects the rows"
                ),
                span,
                vec![edit(span.0, span.1, format!("${v}: {ty}  delete ${v}"))],
                REVIEW,
            ))
        }
        Rule::insert_paren_rec => {
            let ty = s.clone().into_inner().nth(1).unwrap().as_str();
            Err(refusal(
                input,
                Q014,
                "`insert T { … }` takes its assignments in braces alone",
                span,
                vec![edit(
                    span.0,
                    span.1,
                    format!("insert {ty} {{ {} }}", assignments_text(&assigns(&s))),
                )],
                MACHINE,
            ))
        }
        Rule::update_noset_rec => {
            let var = s.clone().into_inner().nth(1).unwrap();
            let e = var.as_span().end();
            Err(refusal(
                input,
                Q005,
                "`update $x` takes `set { … }`",
                span,
                vec![edit(e, e, " set")],
                MACHINE,
            ))
        }
        other => unreachable!("grammar: mutation_stmt holds no {other:?}"),
    }
}

/// Assignments, with the recognised respellings refused together so one
/// suggestion fixes every one of them.
fn assignment_list(
    input: &str,
    pairs: &[Pair<Rule>],
    variable: Option<&str>,
) -> R<Vec<Assignment>> {
    let mut applicability = MACHINE;
    let mut edits = Vec::new();
    let mut first: Option<(&'static str, (usize, usize))> = None;
    let mut note = None;
    for p in pairs {
        let a = p.clone().into_inner().next().unwrap();
        let span = span_of(&a);
        match a.as_rule() {
            Rule::eq_assign_rec => {
                let mut kv = a.clone().into_inner();
                let key = kv.next().unwrap();
                let value = kv.next().unwrap();
                edits.push(edit(key.as_span().end(), value.as_span().start(), ": "));
                first.get_or_insert((
                    "an assignment is `property: value`, not `property = value`",
                    span,
                ));
            }
            Rule::qualified_assign_rec => {
                let mut kv = a.clone().into_inner();
                let target = kv.next().unwrap();
                let value = kv.next().unwrap();
                let mut parts = target.clone().into_inner();
                if Some(parts.next().unwrap().as_str()) != variable {
                    applicability = REVIEW;
                }
                let prop = parts.next().unwrap();
                edits.push(edit(
                    target.as_span().start(),
                    value.as_span().start(),
                    format!("{}: ", prop.as_str()),
                ));
                first.get_or_insert((
                    "an assignment names the property alone; the statement names the variable",
                    span,
                ));
            }
            Rule::meta_assign_rec => note = Some(span),
            _ => {}
        }
    }
    if let Some(span) = note {
        return Err(refusal_note(
            input,
            Q005,
            "a meta-field is not assigned; `@id` is the key property",
            span,
            "<key property>: <value>",
        ));
    }
    if let Some((message, span)) = first {
        let whole = (
            pairs.first().unwrap().as_span().start(),
            input[..pairs.last().unwrap().as_span().end()]
                .trim_end()
                .len(),
        );
        let _ = span;
        return Err(refusal(input, Q005, message, whole, edits, applicability));
    }
    pairs.iter().map(|p| assignment(p.clone())).collect()
}

/// `delete T where φ` / `update T set { … } where φ`: the fix is the group
/// form, `match { $x: T } where φ′  delete $x`, binding the type with a name
/// the declaration does not use, each bare property of `φ` and of the
/// assignments qualified (section 5, and the statement-`where` row of the
/// respelling map, section 6).
/// Over a bound variable, `delete $x where φ`, the predicate joins the
/// group's `where`.
///
/// A statement runs once per row its group selects, and a statement after
/// a group's `match` belongs to that group. So the fix of the first such
/// statement rewrites the rest of its group, `tail`, at once: every
/// statement of the tail that selects no rows of its own (`insert`, a
/// statement over the group's bound variables) stays in the group it was
/// written in, in written order, and each `T … where` statement follows as
/// its own group. A statement written after `update T … where φ` keeps the
/// one run it had, rather than running once per updated row.
fn where_statement(
    s: Pair<Rule>,
    selection: Option<&Pair<Rule>>,
    tail: &[Pair<Rule>],
    has_siblings: bool,
    applicability: Applicability,
) -> Refusal {
    let input = input_of(&s);
    let span = span_of(&s);
    let span = (span.0, input[..span.1].trim_end().len());
    let mut kind = "";
    let mut type_name = "";
    let mut bound = None;
    let mut set: Vec<Pair<Rule>> = Vec::new();
    let mut predicate = None;
    for part in s.clone().into_inner() {
        match part.as_rule() {
            Rule::kw_update => kind = "update",
            Rule::kw_delete => kind = "delete",
            Rule::type_name => type_name = part.as_str(),
            Rule::variable => bound = Some(part.as_str()),
            Rule::assignments => set.extend(
                part.into_inner()
                    .filter(|a| a.as_rule() == Rule::assignment),
            ),
            Rule::expr => predicate = Some(part),
            _ => {}
        }
    }
    let predicate = predicate.expect("grammar: where_stmt holds its predicate");
    let qualified_set = |v: &str| {
        set.iter()
            .map(|a| qualify_bare_names(a, v))
            .map(|t| t.trim().trim_end_matches(',').trim().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    if let Some(var) = bound {
        let name = &var[1..];
        let statement = match kind {
            "update" => format!("update {var} set {{ {} }}", qualified_set(name)),
            _ => format!("delete {var}"),
        };
        let filter = qualify_bare_names(&predicate, name).trim().to_string();
        let message = format!(
            "a statement takes no `where`; the group's `match` selects the rows `{var}` names, its predicate a test in the list"
        );
        let Some(at) = selection.and_then(list_end) else {
            return refusal_note(
                input,
                Q008,
                message,
                span,
                format!("match {{ {var}: <Type>, {filter} }}  {statement}"),
            );
        };
        let edits = vec![
            edit(at, at, format!(", {filter}")),
            edit(span.0, span.1, statement),
        ];
        return refusal(
            input,
            Q008,
            message,
            span,
            edits,
            if has_siblings { REVIEW } else { MACHINE },
        );
    }
    let message = format!(
        "`{kind} {type_name} … where …` is not a statement: a statement names a bound variable, and the group's `match` selects its rows"
    );
    fn typed_where<'i>(q: &Pair<'i, Rule>) -> Option<Pair<'i, Rule>> {
        let inner = q.clone().into_inner().next().unwrap();
        (inner.as_rule() == Rule::where_stmt
            && !inner
                .clone()
                .into_inner()
                .any(|c| c.as_rule() == Rule::variable))
        .then_some(inner)
    }
    // Each statement of the tail keeps the comments written before it,
    // wherever the rewrite moves it; the first statement's stay before the
    // edit.
    // The comments between statement `k - 1` and `k`: those on the line
    // statement `k - 1` ends on trail it, the rest lead statement `k`.
    let between = |k: usize| -> (Vec<String>, Vec<String>) {
        let from = tend(input, &tail[k - 1]);
        let to = tail[k].as_span().start();
        super::trivia::comment_spans(input)
            .into_iter()
            .filter(|(s, e)| *s >= from && *e <= to)
            .map(|(s, e)| (input[from..s].contains('\n'), input[s..e].to_string()))
            .fold(
                (Vec::new(), Vec::new()),
                |(mut same, mut next), (later, c)| {
                    if later {
                        next.push(c)
                    } else {
                        same.push(c)
                    }
                    (same, next)
                },
            )
    };
    // Each statement of the tail keeps the comments written with it,
    // wherever the rewrite moves it: those on the lines before it, and those
    // after it on its last line. The comments before the first statement,
    // and after the last on its line, stay outside the edit.
    let leading = |k: usize| -> String {
        if k == 0 {
            return String::new();
        }
        super::trivia::carried(
            &between(k).1,
            super::trivia::indent_at(input, tail[k].as_span().start()),
        )
    };
    let trailing = |k: usize| -> String {
        if k + 1 >= tail.len() {
            return String::new();
        }
        let same = between(k + 1).0;
        if same.is_empty() {
            String::new()
        } else {
            format!(" {}", same.join(" "))
        }
    };
    type Indexed<'a, 'i> = Vec<(usize, &'a Pair<'i, Rule>)>;
    let (staying, grouped): (Indexed, Indexed) = tail
        .iter()
        .enumerate()
        .partition(|(_, q)| typed_where(q).is_none());
    let groups: Vec<String> = if tail.is_empty() {
        vec![type_where_group(&s)]
    } else {
        grouped
            .iter()
            .map(|(k, q)| {
                format!(
                    "{}{}{}",
                    leading(*k),
                    type_where_group(&typed_where(q).unwrap()),
                    trailing(*k)
                )
            })
            .collect()
    };
    let end = tail.last().map_or(span.1, |q| tend(input, q));
    let text: Vec<String> = staying
        .iter()
        .map(|(k, q)| {
            format!(
                "{}{}{}",
                leading(*k),
                &input[q.as_span().start()..tend(input, q)],
                trailing(*k)
            )
        })
        .chain(groups)
        .collect();
    refusal(
        input,
        Q008,
        message,
        span,
        vec![edit(span.0, end, text.join("\n  "))],
        applicability,
    )
}

/// `T … where φ` as its own group, `match { $x: T, φ′ }  <statement>`,
/// `$x` a name the declaration does not use yet; the name is taken, so the
/// next group binds another.
fn type_where_group(s: &Pair<Rule>) -> String {
    let mut kind = "";
    let mut type_name = "";
    let mut set: Vec<Pair<Rule>> = Vec::new();
    let mut predicate = None;
    for part in s.clone().into_inner() {
        match part.as_rule() {
            Rule::kw_update => kind = "update",
            Rule::kw_delete => kind = "delete",
            Rule::type_name => type_name = part.as_str(),
            Rule::assignments => set.extend(
                part.into_inner()
                    .filter(|a| a.as_rule() == Rule::assignment),
            ),
            Rule::expr => predicate = Some(part),
            _ => {}
        }
    }
    let predicate = predicate.expect("grammar: where_stmt holds its predicate");
    let v = fresh_name(type_name);
    with_ctx(|c| c.vars.insert(v.clone()));
    let filter = qualify_bare_names(&predicate, &v);
    let statement = match kind {
        "update" => format!(
            "update ${v} set {{ {} }}",
            set.iter()
                .map(|a| qualify_bare_names(a, &v))
                .map(|t| t.trim().trim_end_matches(',').trim().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        _ => format!("delete ${v}"),
    };
    format!(
        "match {{ ${v}: {type_name}, {} }}  {statement}",
        filter.trim()
    )
}

/// The text of `pair` with each bare name and bare meta-field in operand
/// position written as a property of `$var`; the endpoint names `from` and
/// `to` become `$var.@src` and `$var.@dst`.
fn qualify_bare_names(pair: &Pair<Rule>, var: &str) -> String {
    // The construct's tokens, never the comment after its last one.
    let source = token_text(pair);
    let base = pair.as_span().start();
    let mut edits: Vec<(usize, usize, String)> = pair
        .clone()
        .into_inner()
        .flatten()
        .filter(|p| p.as_rule() == Rule::operand)
        .filter_map(|p| p.into_inner().next())
        .filter_map(|p| {
            let (s, e) = (p.as_span().start() - base, p.as_span().end() - base);
            match p.as_rule() {
                Rule::bare_name_rec => Some(match p.as_str() {
                    "from" => (s, e, format!("${var}.@src")),
                    "to" => (s, e, format!("${var}.@dst")),
                    name => (s, e, format!("${var}.{name}")),
                }),
                Rule::meta_field => Some((s, e, format!("${var}.{}", p.as_str()))),
                _ => None,
            }
        })
        .collect();
    edits.sort_by_key(|e| std::cmp::Reverse(e.0));
    let mut out = source.to_string();
    for (s, e, r) in edits {
        out.replace_range(s..e, &r);
    }
    out
}

fn assignment(pair: Pair<Rule>) -> R<Assignment> {
    let input = input_of(&pair);
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap();
    let at = SourceSpan::of(input, name.as_span().start(), name.as_span().end());
    let property = name.as_str().to_string();
    let value = inner.next().unwrap();
    let value = match value.as_rule() {
        Rule::null_value => Expr::Literal(Literal::Null),
        _ => expr(value)?,
    };
    Ok(Assignment {
        property,
        value,
        at,
    })
}

/// Descend through single-child expression rules to a pair of `rule`.
fn lone<'i>(pair: &Pair<'i, Rule>, rule: Rule) -> Option<Pair<'i, Rule>> {
    let mut p = pair.clone();
    loop {
        if p.as_rule() == rule {
            return Some(p);
        }
        let mut inner = p.clone().into_inner();
        let child = inner.next()?;
        if inner.next().is_some() {
            return None;
        }
        if !matches!(
            p.as_rule(),
            Rule::element
                | Rule::test
                | Rule::expr
                | Rule::or_expr
                | Rule::and_expr
                | Rule::not_expr
                | Rule::comparison
                | Rule::sum
                | Rule::product
                | Rule::unary
                | Rule::operand
                | Rule::literal
                | Rule::relation_expr
        ) {
            return None;
        }
        p = child;
    }
}

/// The element kind under an `element` pair.
fn kind<'i>(p: &Pair<'i, Rule>) -> Pair<'i, Rule> {
    if p.as_rule() == Rule::element {
        p.clone().into_inner().next().unwrap()
    } else {
        p.clone()
    }
}

fn child<'i>(p: &Pair<'i, Rule>, rule: Rule) -> Option<Pair<'i, Rule>> {
    p.clone().into_inner().find(|c| c.as_rule() == rule)
}

/// Whether an expression's top level is an `or` of two or more operands.
fn top_level_or(e: &Pair<Rule>) -> bool {
    let or = if e.as_rule() == Rule::or_expr {
        Some(e.clone())
    } else {
        lone(e, Rule::or_expr).or_else(|| child(e, Rule::or_expr))
    };
    or.is_some_and(|o| {
        o.into_inner()
            .filter(|c| c.as_rule() == Rule::and_expr)
            .count()
            > 1
    })
}

/// An expression's text as one conjunct of an `and`: parenthesized when its
/// top level is an `or`.
fn pred_text(e: &Pair<Rule>) -> String {
    let text = token_text(e).to_string();
    if top_level_or(e) {
        format!("({text})")
    } else {
        text
    }
}

/// The expression of a `where`, as the test the fix writes in its place:
/// the same term.
fn where_expr_text(w: &Pair<Rule>) -> String {
    let e = child(w, Rule::expr).expect("grammar: a where holds its expression");
    token_text(&e).trim().to_string()
}

/// Every child of `p` that is a `rule`, in order.
fn children<'i>(p: &Pair<'i, Rule>, rule: Rule) -> Vec<Pair<'i, Rule>> {
    p.clone()
        .into_inner()
        .filter(|c| c.as_rule() == rule)
        .collect()
}

/// Where an element appended to a `match { … }` list is written: just after
/// its last element's last token.
fn list_end(m: &Pair<Rule>) -> Option<usize> {
    let list = child(m, Rule::elements)?;
    let last = list.into_inner().rfind(|c| c.as_rule() == Rule::element)?;
    Some(token_end(&last))
}

/// The tests of a `not { … }` block whose every element is a test, in
/// written order, a `where` in it last; `None` for any other block. Such a
/// block binds nothing: it tests the row it is written on.
fn only_filters(block: &Pair<Rule>) -> Option<Vec<String>> {
    let body = child(block, Rule::block_body)?;
    let elements = child(&body, Rule::elements)?;
    let mut preds = Vec::new();
    for e in elements
        .into_inner()
        .filter(|e| e.as_rule() == Rule::element)
    {
        let k = kind(&e);
        if k.as_rule() != Rule::test || keyword_filter(&k).is_some() {
            return None;
        }
        let x = k.clone().into_inner().next()?;
        expr(x.clone()).ok()?;
        preds.push(pred_text(&x));
    }
    for w in children(&body, Rule::where_rec) {
        let e = child(&w, Rule::expr)?;
        preds.push(pred_text(&e));
    }
    (!preds.is_empty()).then_some(preds)
}

/// A `not { … }` block's content rewritten as a block's braces hold it,
/// its nested blocks included, a `where` in it a test where it stands;
/// `None` when an element is refused on its own, whose text then stays as
/// written.
fn rendered_block(negation: &Pair<Rule>) -> Option<String> {
    let body = child(negation, Rule::block_body)?;
    let list = child(&body, Rule::elements)?;
    let mut pieces = Pieces::default();
    if pieces.collect(&list).is_some() {
        return None;
    }
    for w in children(&body, Rule::where_rec) {
        pieces.push_element(where_expr_text(&w));
    }
    Some(pieces.render_block())
}

/// The text between the outermost braces of `p`, trimmed.
fn inner_text(p: &Pair<Rule>) -> String {
    let t = p.as_str();
    let open = t.find('{').map_or(0, |i| i + 1);
    let close = t.rfind('}').unwrap_or(t.len());
    t[open..close.max(open)].trim().to_string()
}

/// What a list of elements holds when it is rewritten: the elements as
/// written or repaired, in written order, and the first problem found, by
/// position. A rebuilt `match { … }` is one suggestion that repairs every
/// problem of the list at once.
#[derive(Default)]
struct Pieces {
    elements: Vec<String>,
    /// The comments written before the element being read, which the
    /// first piece it writes carries ([`super::trivia::carried`]).
    leading: String,
    problem: Option<(QueryCode, String, usize)>,
}

/// One problem of an element list.
fn note_problem(
    problem: &mut Option<(QueryCode, String, usize)>,
    code: QueryCode,
    message: &str,
    at: usize,
) {
    if problem.as_ref().is_none_or(|(_, _, b)| at < *b) {
        *problem = Some((code, message.to_string(), at));
    }
}

impl Pieces {
    /// An element of the rebuilt list, after the comments written before
    /// the element it came from.
    fn push_element(&mut self, text: String) {
        let lead = std::mem::take(&mut self.leading);
        self.elements.push(format!("{lead}{text}"));
    }

    /// The elements of an `elements` pair, a missing comma among them a
    /// problem; returns the first element refused on its own (a foreign
    /// form, say).
    fn collect<'i>(&mut self, list: &Pair<'i, Rule>) -> Option<Pair<'i, Rule>> {
        let mut own = None;
        let mut gap: Option<usize> = None;
        // Where the last element's last token ends: a missing comma goes
        // there, before any comment or line break after it.
        let mut last_end: Option<usize> = None;
        for c in list.clone().into_inner() {
            match c.as_rule() {
                Rule::missing_comma_rec => {
                    gap = Some(last_end.unwrap_or(c.as_span().start()));
                }
                Rule::element => {
                    if let Some(at) = gap.take() {
                        note_problem(
                            &mut self.problem,
                            Q016,
                            "elements are separated by commas; a space or a newline is not a separator",
                            at,
                        );
                    }
                    let input = input_of(list);
                    let from = last_end.unwrap_or(list.as_span().start());
                    self.leading = super::trivia::carried(
                        &super::trivia::comments_in(input, from, c.as_span().start()),
                        super::trivia::indent_at(input, c.as_span().start()),
                    );
                    last_end = Some(token_end(&c));
                    if self.item(&c) && own.is_none() {
                        own = Some(c);
                    }
                    self.leading.clear();
                }
                _ => {}
            }
        }
        // The comments after the last element, up to the list's end, stay
        // after the last piece it wrote.
        if let Some(from) = last_end {
            let input = input_of(list);
            let after = super::trivia::comments_after(input, from);
            if !after.is_empty() {
                let indent = super::trivia::indent_at(input, from).to_string();
                let tail = format!(" {}", super::trivia::carried(&after, &indent));
                if let Some(last) = self.elements.last_mut() {
                    last.push_str(&tail);
                }
            }
        }
        own
    }

    /// Elements given one by one (written bare in a write body).
    fn collect_items<'i>(&mut self, items: impl Iterator<Item = Pair<'i, Rule>>) {
        for e in items {
            self.item(&e);
        }
    }

    /// One element: kept, or repaired in place; true when it is refused on
    /// its own.
    fn item(&mut self, e: &Pair<Rule>) -> bool {
        let k = kind(e);
        let at = k.as_span().start();
        match k.as_rule() {
            // A test that is a lone element keyword, or whose expression is
            // refused on its own (a bare name), is refused on its own.
            Rule::test
                if keyword_filter(&k).is_some()
                    || expr(k.clone().into_inner().next().unwrap()).is_err() =>
            {
                self.push_element(token_text(e).to_string());
                return true;
            }
            Rule::negation_rec => {
                // A block whose only content is a test of outer names
                // (`not { $p.name = "bob" }`) kept the rows its test did not
                // hold on, a null one included: the respelling map's
                // `not coalesce(φ, false)`. Any other block is `not exists`.
                let filters = only_filters(&k);
                let text = match filters {
                    Some(preds) => format!("not coalesce({}, false)", preds.join(" and ")),
                    // The block's own elements rewritten the same way, so
                    // one suggestion repairs every nested level at once.
                    None => format!(
                        "not exists {{ {} }}",
                        rendered_block(&k).unwrap_or_else(|| inner_text(&k))
                    ),
                };
                self.push_element(text);
                note_problem(
                    &mut self.problem,
                    Q012,
                    "`not { … }` is the test `not exists { … }`",
                    at,
                );
            }
            Rule::binding_brace_filter if child(&k, Rule::brace_items_rec).is_some() => {
                let mut inner = k.clone().into_inner();
                let var = inner.next().unwrap().as_str();
                let ty = inner.next().unwrap().as_str();
                self.push_element(format!("{var}: {ty}"));
                for item in child(&k, Rule::brace_items_rec).unwrap().into_inner() {
                    let it = item.into_inner().next().unwrap();
                    let mut parts = it.clone().into_inner();
                    let key = parts.next().unwrap().as_str();
                    match it.as_rule() {
                        Rule::prop_match => {
                            let value = token_text(&parts.next().unwrap()).trim();
                            self.push_element(format!("{var}.{key} = {value}"));
                        }
                        _ => {
                            let op = parts.next().unwrap().as_str();
                            let value = token_text(&parts.next().unwrap()).trim();
                            self.push_element(format!("{var}.{key} {op} {value}"));
                        }
                    }
                }
                note_problem(
                    &mut self.problem,
                    Q027,
                    "a binding's braces hold `property: value` equalities only: a comparison on its property is a test after it",
                    at,
                );
            }
            Rule::binding_paren_rec if child(&k, Rule::prop_match_list).is_some() => {
                let mut inner = k.clone().into_inner();
                let var = inner.next().unwrap().as_str();
                let head = inner.next().unwrap();
                let ty = head.as_str().trim_end_matches('(').trim();
                self.push_element(format!("{var}: {ty}"));
                for pm in child(&k, Rule::prop_match_list).unwrap().into_inner() {
                    let mut kv = pm.into_inner();
                    let key = kv.next().unwrap().as_str();
                    let value = kv.next().unwrap();
                    self.push_element(format!("{var}.{key} = {}", token_text(&value).trim()));
                }
                note_problem(
                    &mut self.problem,
                    Q014,
                    "a binding is `$x: Type`; its property tests are comparisons after it",
                    at,
                );
            }
            Rule::blockless_rec => {
                let word = k.clone().into_inner().next().unwrap();
                let pattern = k.clone().into_inner().nth(1).unwrap();
                let w = if word.as_str() == "not" {
                    "not exists"
                } else {
                    "exists"
                };
                self.push_element(format!("{w} {{ {} }}", token_text(&pattern).trim()));
                note_problem(
                    &mut self.problem,
                    Q014,
                    "a pattern test takes its pattern in braces: `not exists { … }`",
                    at,
                );
            }
            Rule::prefix_rec => {
                let inner = k.clone().into_inner().nth(1).unwrap();
                self.push_element(token_text(&inner).trim().to_string());
                note_problem(
                    &mut self.problem,
                    Q014,
                    "`filter` is not GQ: a filter is a test, an element of the `match` list",
                    at,
                );
            }
            Rule::let_clause
            | Rule::from_clause
            | Rule::optional_block
            | Rule::binding
            | Rule::traversal
            | Rule::test => self.push_element(token_text(e).to_string()),
            _ => {
                self.push_element(token_text(e).to_string());
                return true;
            }
        }
        false
    }

    /// `match { elements }`.
    fn render_match(&self) -> String {
        format!("match {{ {} }}", self.elements.join(", "))
    }

    /// `elements`, a block's braces' content.
    fn render_block(&self) -> String {
        self.elements.join(", ")
    }
}

/// The list's elements built, or the refusal of its first problem: an
/// element refused on its own, or the list rewritten as `rebuild` writes
/// `pieces` over `region`.
fn build_elements(
    list: &Pair<Rule>,
    mut pieces: Pieces,
    own: Option<Pair<Rule>>,
    region: (usize, usize),
    rebuild: impl Fn(&Pieces) -> String,
) -> R<(Vec<Element>, Vec<SourceSpan>, Vec<BraceSpans>)> {
    let input = input_of(list);
    let problem = pieces.problem.take();
    let pairs: Vec<Pair<Rule>> = list
        .clone()
        .into_inner()
        .filter(|c| c.as_rule() == Rule::element)
        .collect();
    if let Some(own) = &own {
        if problem
            .as_ref()
            .is_none_or(|(_, _, at)| own.as_span().start() < *at)
        {
            let i = pairs
                .iter()
                .position(|p| p.as_span().start() == own.as_span().start())
                .unwrap_or(0);
            element(own.clone(), &pairs[..i])?;
        }
    }
    if let Some((code, message, at)) = problem {
        let end = input[..region.1].trim_end().len();
        let mut refused = refusal(
            input,
            code,
            message,
            (region.0, end),
            vec![edit(region.0, end, rebuild(&pieces))],
            MACHINE,
        );
        refused.diagnostic.position = Some(Position::at(input, at));
        return Err(refused);
    }
    let mut spans = Vec::new();
    let mut elements = Vec::new();
    let mut braces = Vec::new();
    for (i, p) in pairs.iter().enumerate() {
        elements.extend(recovered(element(p.clone(), &pairs[..i])));
        match prop_map(p) {
            None => spans.push(element_span(p)),
            Some((head, items, written)) => {
                spans.push(head);
                for item in items {
                    if let Some((test, span)) = recovered(item) {
                        elements.push(test);
                        spans.push(span);
                    }
                }
                braces.push(written);
            }
        }
    }
    Ok((elements, spans, braces))
}

/// A binding's property braces desugared: the span of the binding `$x: T`,
/// the test `$x.p = e` of each item with its span, the item `p: e`, and the
/// braces' spans.
type Desugared = (SourceSpan, Vec<R<(Element, SourceSpan)>>, BraceSpans);

/// A binding written with property braces, `$x: T { p: e, … }`, desugared,
/// its tests in written order. The braces are defined by this desugaring
/// alone: the tree is the written-out form's. `None` for any other element.
fn prop_map(p: &Pair<Rule>) -> Option<Desugared> {
    let c = kind(p);
    if c.as_rule() != Rule::binding {
        return None;
    }
    let map = child(&c, Rule::prop_map)?;
    let input = input_of(p);
    let mut inner = c.clone().into_inner();
    let var = inner.next().unwrap();
    let ty = inner.next().unwrap();
    let head = (var.as_span().start(), token_end(&ty));
    let variable = var.as_str()[1..].to_string();
    let mut items = Vec::new();
    let mut written = Vec::new();
    for pm in child(&map, Rule::prop_match_list).unwrap().into_inner() {
        let item = span_of(&pm);
        let mut kv = pm.into_inner();
        let key = kv.next().unwrap();
        let value = kv.next().unwrap();
        let (key_range, value_range) = (written_range(&key), written_range(&value));
        let value_text = token_text(&value).trim().to_string();
        written.push(BraceItem {
            key: key_range,
            key_text: key.as_str().to_string(),
            value: value_range,
            value_text: value_text.clone(),
        });
        let property = key.as_str().to_string();
        let left = format!("{}.{property}", var.as_str());
        let test = expr(value).map(|right| {
            let at = SourceSpan {
                operands: vec![left, value_text],
                ranges: vec![key_range, value_range],
                ..SourceSpan::of(input, item.0, item.1)
            };
            let test = Expr::Compare {
                op: CompOp::Eq,
                left: Box::new(Expr::Prop {
                    variable: variable.clone(),
                    property,
                }),
                right: Box::new(right),
                at,
            };
            (Element::Test(test), SourceSpan::of(input, item.0, item.1))
        });
        items.push(test);
    }
    let spans = BraceSpans {
        region: span_of(p),
        head,
        head_text: input[head.0..head.1].to_string(),
        variable: var.as_str().to_string(),
        items: written,
    };
    Some((SourceSpan::of(input, head.0, head.1), items, spans))
}

/// An element's [`SourceSpan`]; a triple's carries the byte ranges of its
/// two ends, source then destination, where its `T82` fix swaps them, and a
/// `from`'s the byte range of its relation, after which its `T85` fix writes
/// or removes `as`.
fn element_span(p: &Pair<Rule>) -> SourceSpan {
    let mut span = source_span(p);
    let c = kind(p);
    if c.as_rule() == Rule::traversal {
        let ends: Vec<Pair<Rule>> = c
            .clone()
            .into_inner()
            .filter(|e| e.as_rule() == Rule::variable)
            .collect();
        if let [src, dst] = ends.as_slice() {
            span.ranges = vec![written_range(src), written_range(dst)];
            // The edge's name, where one is named alone: a fix of its
            // spelling replaces it.
            let names: Vec<Pair<Rule>> = c
                .into_inner()
                .flatten()
                .filter(|e| e.as_rule() == Rule::edge_ident)
                .collect();
            if let [name] = names.as_slice() {
                span.ranges.push(written_range(name));
            }
        }
    } else if c.as_rule() == Rule::from_clause
        && let Some(rel) = c.into_inner().find(|e| e.as_rule() == Rule::relation_expr)
    {
        span.ranges = vec![written_range(&rel)];
    }
    span
}

/// The message of `Q025`, a `where` in any scope.
const WHERE_MESSAGE: &str = "`where` is not GQ: a test is an element of the `match` list, joined to the others by `and`; its expression moves into the list as the last element";

/// `Q025` for the `where`s of one element list, when they are its only
/// problem: each expression appended to the list as its last element, the
/// same term, and each `where` removed, so the rest of the text keeps its
/// layout. `region` is the list's construct, the `match` and the `where`s
/// after it, whose repaired text the printed fix shows.
fn where_refusal(list: &Pair<Rule>, where_recs: &[Pair<Rule>], region: (usize, usize)) -> Refusal {
    let input = input_of(list);
    let last = list
        .clone()
        .into_inner()
        .rfind(|c| c.as_rule() == Rule::element)
        .expect("grammar: a list holds an element");
    let at = token_end(&last);
    let appended: String = where_recs
        .iter()
        .map(|w| format!(", {}", where_expr_text(w)))
        .collect();
    let mut edits = vec![edit(at, at, appended)];
    for w in where_recs {
        let (ws, we) = span_of(w);
        let we = input[..we].trim_end().len();
        // The whitespace before the word goes with it, unless a line
        // comment ends there, whose line break stays; a `where` written
        // inside the braces, right after the last element, starts there.
        let trimmed = input[..ws].trim_end().len();
        let line = input[..trimmed].rfind('\n').map_or(0, |n| n + 1);
        let ws = if super::trivia::comment_spans(input)
            .iter()
            .any(|(cs, ce)| *ce == trimmed && *cs >= line && input[*cs..].starts_with("//"))
        {
            ws
        } else {
            trimmed.max(at)
        };
        if ws == at {
            edits[0] = edit(at, we, edits[0].replacement.clone());
        } else {
            edits.push(edit(ws, we, ""));
        }
    }
    edits.sort_by_key(|e| (e.start, e.end));
    let first = &where_recs[0];
    let mut refused = refusal(input, Q025, WHERE_MESSAGE, region, edits, MACHINE);
    refused.diagnostic.position = Some(Position::at(input, first.as_span().start()));
    refused
}

/// A `match { … }` (a read's or a write group's) and any `where` written
/// after it or inside its braces.
fn match_pattern(m: &Pair<Rule>, after: &[Pair<Rule>]) -> R<Pattern> {
    let input = input_of(m);
    let list = child(m, Rule::elements).expect("grammar: match holds its elements");
    let mut where_recs = children(m, Rule::where_rec);
    where_recs.extend(after.iter().cloned());
    let mut pieces = Pieces::default();
    let own = pieces.collect(&list);
    let region = (
        m.as_span().start(),
        after
            .last()
            .map_or(m.as_span().end(), |w| w.as_span().end()),
    );
    if !where_recs.is_empty() {
        if pieces.problem.is_none() && own.is_none() {
            return Err(where_refusal(&list, &where_recs, region));
        }
        for w in &where_recs {
            pieces.push_element(where_expr_text(w));
            note_problem(
                &mut pieces.problem,
                Q025,
                WHERE_MESSAGE,
                w.as_span().start(),
            );
        }
    }
    let (elements, spans, braces) =
        build_elements(&list, pieces, own, region, Pieces::render_match)?;
    let close = input[..m.as_span().end()].trim_end().len();
    Ok(Pattern {
        elements,
        spans: PatternSpans {
            elements: spans,
            close: Some(close),
            braces,
        },
    })
}

/// A block's or an `optional`'s braces: its element list, a `where` in it
/// refused.
fn block_pattern(body: &Pair<Rule>) -> R<Pattern> {
    let list = child(body, Rule::elements).expect("grammar: a block holds its elements");
    let where_recs = children(body, Rule::where_rec);
    let mut pieces = Pieces::default();
    let own = pieces.collect(&list);
    if !where_recs.is_empty() {
        if pieces.problem.is_none() && own.is_none() {
            return Err(where_refusal(&list, &where_recs, span_of(body)));
        }
        for w in &where_recs {
            pieces.push_element(where_expr_text(w));
            note_problem(
                &mut pieces.problem,
                Q025,
                WHERE_MESSAGE,
                w.as_span().start(),
            );
        }
    }
    let region = span_of(body);
    let (elements, spans, braces) =
        build_elements(&list, pieces, own, region, Pieces::render_block)?;
    Ok(Pattern {
        elements,
        spans: PatternSpans {
            elements: spans,
            close: None,
            braces,
        },
    })
}

/// `Q016` for a list whose items are separated by whitespace alone: one
/// suggestion inserting every missing comma.
fn missing_commas(list: &Pair<Rule>, what: &str) -> R<()> {
    let input = input_of(list);
    // The comma goes right after the item before the gap, never after a
    // comment that follows it.
    let items: Vec<Pair<Rule>> = list.clone().into_inner().collect();
    let edits: Vec<TextEdit> = items
        .iter()
        .enumerate()
        .filter(|(_, c)| c.as_rule() == Rule::missing_comma_rec)
        .map(|(i, c)| {
            // A parsed item's span ends at its last token, before any
            // comment or line break after it.
            let at = match i.checked_sub(1).map(|before| &items[before]) {
                Some(before) => token_end(before),
                None => c.as_span().start(),
            };
            edit(at, at, ",")
        })
        .collect();
    let Some(first) = edits.first().map(|e| e.start) else {
        return Ok(());
    };
    let mut refused = refusal(
        input,
        Q016,
        format!("{what} are separated by commas; a space or a newline is not a separator"),
        span_of(list),
        edits,
        MACHINE,
    );
    refused.diagnostic.position = Some(Position::at(input, first));
    Err(refused)
}

/// A lone bare word at element start that is an element keyword written
/// without what it takes: refused with that keyword's message.
fn keyword_filter(k: &Pair<Rule>) -> Option<Refusal> {
    let input = input_of(k);
    let e = k.clone().into_inner().next()?;
    let word = lone(&e, Rule::bare_name_rec)?;
    let span = span_of(&word);
    let (message, note) = match word.as_str() {
        "from" => (
            "`from` takes a relation: an inline read `{ match { … } return { … } }`, `$r`, or a call",
            "from { match { … } return { … } }",
        ),
        "let" => (
            "`let` names a value: `let $name = <value>`",
            "let $name = <value>",
        ),
        "optional" | "exists" | "not" => (
            "this word takes a block of elements in braces",
            "optional { … }",
        ),
        _ => return None,
    };
    Some(refusal_note(input, Q024, message, span, note))
}

/// `$a knows*{1,3} $b` drops the star; `$a knows* $b` has no bounds to keep,
/// so its note shows a range.
fn star_range(input: &str, triple: &Pair<Rule>) -> Refusal {
    let star = triple
        .clone()
        .into_inner()
        .find(|p| p.as_rule() == Rule::star_mark)
        .expect("grammar: a star range holds its star");
    let bounded = triple
        .clone()
        .into_inner()
        .any(|p| p.as_rule() == Rule::traversal_bounds);
    let message = "a hop range is written `{min,max}` after the edge, with no `*`; only `shortest` takes an unbounded range, and this release does not support `shortest` yet";
    if bounded {
        let (s, e) = span_of(&star);
        refusal(
            input,
            Q014,
            message,
            span_of(triple),
            vec![edit(s, e, "")],
            MACHINE,
        )
    } else {
        refusal_note(input, Q014, message, span_of(triple), "$a knows{1,3} $b")
    }
}

/// Cypher's `… WITH x, agg AS n …`: the elements before it become an inline
/// read whose `return` is the `with` items, drawn with `from`.
fn with_clause(input: &str, before: &[Pair<Rule>], with: &Pair<Rule>) -> Refusal {
    // Each item as a return item: a bare alias is written `$n`.
    let items: Vec<String> = with
        .clone()
        .into_inner()
        .filter(|p| p.as_rule() == Rule::with_item)
        .map(|p| {
            let mut parts = p.clone().into_inner();
            let value = parts.next().expect("grammar: a with item's value");
            match parts.find(|a| a.as_rule() == Rule::expr_ident) {
                Some(alias) => format!("{} as ${}", token_text(&value).trim(), alias.as_str()),
                None => token_text(&p).trim().to_string(),
            }
        })
        .collect();
    let message = "`with` is Cypher's; GQ draws an intermediate result with `from { match { … } return { … } }`";
    let Some(first) = before.first() else {
        return refusal_note(
            input,
            Q014,
            message,
            span_of(with),
            "from { match { … } return { … } }",
        );
    };
    let start = first.as_span().start();
    let elements = input[start..with.as_span().start()]
        .trim()
        .trim_end_matches(',')
        .trim();
    let span = (start, with.as_span().end());
    refusal(
        input,
        Q014,
        message,
        span,
        vec![edit(
            span.0,
            span.1,
            format!(
                "from {{ match {{ {elements} }} return {{ {} }} }}",
                items.join(", ")
            ),
        )],
        MACHINE,
    )
}

/// Merge an inner refusal's edits into an outer recognizer's edits, so one
/// suggestion repairs both (the outer construct is the span).
fn compose_inner(outer: Vec<TextEdit>, inner: Result<Element, Refusal>) -> R<Vec<TextEdit>> {
    match inner {
        Ok(_) => Ok(outer),
        Err(r) if !r.edits().is_empty() => {
            let mut all = outer;
            for e in r.edits() {
                if !all.iter().any(|o| o.start < e.end && e.start < o.end) {
                    all.push(e.clone());
                }
            }
            Ok(all)
        }
        Err(r) => Err(r),
    }
}

/// One element; `before` are the elements written before it in its list.
/// A recognizer is refused with its fix.
fn element(pair: Pair<Rule>, before: &[Pair<Rule>]) -> R<Element> {
    crate::stack::deep(|| {
        let input = input_of(&pair);
        let c = kind(&pair);
        let span = span_of(&c);
        match c.as_rule() {
            Rule::let_clause => {
                let mut inner = c.into_inner().filter(|p| p.as_rule() != Rule::kw_let);
                let name = inner.next().unwrap().as_str()[1..].to_string();
                let value = inner.next().unwrap();
                let value = match value.as_rule() {
                    Rule::inline_read => LetValue::Relation(Box::new(inline_read(value)?)),
                    _ => LetValue::Expr(expr(value)?),
                };
                Ok(Element::Let { name, value })
            }
            Rule::from_clause => {
                let mut inner = c.into_inner();
                let rel = inner.find(|p| p.as_rule() == Rule::relation_expr).unwrap();
                let named =
                    inner.find(|p| matches!(p.as_rule(), Rule::variable | Rule::bare_alias_rec));
                if let Some(bare) = named
                    .as_ref()
                    .filter(|p| p.as_rule() == Rule::bare_alias_rec)
                {
                    return Err(bare_alias(bare));
                }
                let score = named.map(|v| v.as_str()[1..].to_string());
                Ok(Element::From {
                    rel: relation(rel)?,
                    score,
                })
            }
            Rule::from_paren_rec => {
                let rel = c
                    .clone()
                    .into_inner()
                    .find(|p| p.as_rule() == Rule::relation_expr)
                    .unwrap();
                Err(refusal(
                    input,
                    Q019,
                    "`from` takes the relation itself, not in parentheses",
                    span,
                    vec![edit(
                        span.0,
                        span.1,
                        format!("from {}", token_text(&rel).trim()),
                    )],
                    MACHINE,
                ))
            }
            Rule::optional_block => {
                let body = child(&c, Rule::block_body).unwrap();
                Ok(Element::Optional(block_pattern(&body)?))
            }
            Rule::binding => {
                let mut inner = c.into_inner();
                let variable = inner.next().unwrap().as_str()[1..].to_string();
                let type_name = inner.next().unwrap().as_str().to_string();
                Ok(Element::Binding {
                    variable,
                    type_name,
                })
            }
            Rule::binding_brace_filter => {
                let mut inner = c.clone().into_inner();
                let var = inner.next().unwrap().as_str();
                let ty = inner.next().unwrap().as_str();
                Err(refusal_note(
                    input,
                    Q027,
                    "a binding's braces hold `property: value` equalities only; any other test of its properties is a comparison after the binding",
                    span,
                    format!("match {{ {var}: {ty}, {var}.<property> = <value> }}"),
                ))
            }
            Rule::binding_paren_rec => {
                let mut inner = c.clone().into_inner();
                let head = inner.nth(1).unwrap();
                let ty = head.as_str().trim_end_matches('(').trim();
                let args = inner.find(|a| a.as_rule() == Rule::call_args);
                let name = lower_first(ty);
                Err(refusal(
                    input,
                    Q014,
                    "the view binding `$x: View(args)` was withdrawn: a declared read is drawn with `from name(args)`",
                    span,
                    vec![edit(
                        span.0,
                        span.1,
                        format!(
                            "from {name}({})",
                            args.map(|a| token_text(&a).trim().to_string())
                                .unwrap_or_default()
                        ),
                    )],
                    REVIEW,
                ))
            }
            Rule::binding_lower_rec => {
                let ident = c.clone().into_inner().nth(1).unwrap();
                let (s, e) = span_of(&ident);
                Err(refusal(
                    input,
                    Q014,
                    format!(
                        "a type name starts with an uppercase letter; `{}` is a property or edge name",
                        ident.as_str()
                    ),
                    span,
                    vec![edit(s, e, upper_first(ident.as_str()))],
                    REVIEW,
                ))
            }
            Rule::traversal => Ok(Element::Traversal(traversal(c)?)),
            Rule::arrow_traversal => Err(arrow(c)),
            Rule::cypher_pattern => Err(cypher_pattern(c)),
            Rule::list_to_rows => Err(list_to_rows(c)),
            Rule::match_prefix_rec => {
                let word = c.clone().into_inner().next().unwrap();
                let inner = c.clone().into_inner().nth(1).unwrap();
                let (ws, we) =
                    with_trailing_ws(input, word.as_span().start(), word.as_span().end());
                let edits = compose_inner(vec![edit(ws, we, "")], element(inner, &[]))?;
                Err(refusal(
                    input,
                    Q014,
                    "`match` wraps a read's elements once, in braces",
                    span,
                    edits,
                    MACHINE,
                ))
            }
            Rule::with_rec => Err(with_clause(input, before, &c)),
            Rule::star_range_rec => Err(star_range(input, &c)),
            Rule::call_block_rec => {
                let word = c.clone().into_inner().next().unwrap();
                let (s, e) = span_of(&word);
                Err(refusal(
                    input,
                    Q014,
                    "`call { … }` is Cypher's; GQ draws the rows of an inline read with `from { … }`",
                    span,
                    vec![edit(s, e, "from")],
                    MACHINE,
                ))
            }
            Rule::optional_rec => {
                let mut edits = Vec::new();
                let mut parts = c.clone().into_inner().peekable();
                let word = parts.next().unwrap();
                if word.as_str() != "optional" {
                    edits.push(edit(
                        word.as_span().start(),
                        word.as_span().end(),
                        "optional",
                    ));
                }
                let rest: Vec<Pair<Rule>> = parts.collect();
                if let Some(m) = rest.iter().find(|p| p.as_rule() == Rule::fw_match) {
                    let (s, e) = with_trailing_ws(input, m.as_span().start(), m.as_span().end());
                    edits.push(edit(s, e, ""));
                }
                let elements: Vec<Pair<Rule>> = rest
                    .iter()
                    .flat_map(|p| match p.as_rule() {
                        Rule::element => vec![p.clone()],
                        Rule::elements => p
                            .clone()
                            .into_inner()
                            .filter(|e| e.as_rule() == Rule::element)
                            .collect(),
                        _ => Vec::new(),
                    })
                    .collect();
                let braced = rest.iter().any(|p| p.as_rule() == Rule::elements);
                if !braced {
                    if let Some(cl) = elements.first() {
                        let (s, e) = span_of(cl);
                        let e = input[..e].trim_end().len();
                        edits.push(edit(s, s, "{ "));
                        edits.push(edit(e, e, " }"));
                    }
                }
                let mut all = edits;
                for cl in elements {
                    all = compose_inner(all, element(cl, &[]))?;
                }
                Err(refusal(
                    input,
                    Q014,
                    "`optional` takes its elements in braces: `optional { … }`",
                    span,
                    all,
                    MACHINE,
                ))
            }
            Rule::detach_rec => {
                let (s, e) = with_trailing_ws(input, span.0, span.1);
                Err(refusal(
                    input,
                    Q014,
                    "`detach` is Cypher's; GQ's `delete` of a node removes its edges",
                    span,
                    vec![edit(s, e, "")],
                    MACHINE,
                ))
            }
            Rule::test => {
                if let Some(r) = keyword_filter(&c) {
                    return Err(r);
                }
                Ok(Element::Test(expr(c.into_inner().next().unwrap())?))
            }
            Rule::stray_braces_rec => Err(refusal_note(
                input,
                Q027,
                "an element does not start with `{`; a test of a binding's properties is a comparison after the binding",
                span,
                "match { $x: Type, $x.<property> = <value> }",
            )),
            // A recognizer the list repairs in place (`not { … }`, braces
            // holding a comparison, a blockless pattern test, `filter`), met inside
            // another recognizer's own elements: its repair alone.
            _ => {
                let mut pieces = Pieces::default();
                pieces.item(&pair);
                let (code, message, _) = pieces
                    .problem
                    .take()
                    .expect("an element the list repairs notes its problem");
                Err(refusal(
                    input,
                    code,
                    message,
                    span,
                    vec![edit(span.0, span.1, pieces.render_block())],
                    MACHINE,
                ))
            }
        }
    })
}

fn lower_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_ascii_lowercase().to_string() + c.as_str(),
        None => String::new(),
    }
}

fn upper_first(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_ascii_uppercase().to_string() + c.as_str(),
        None => String::new(),
    }
}

/// A Cypher relationship type as a GQ edge name: `KNOWS` → `knows`,
/// `WORKS_AT` → `worksAt`, `Knows` → `knows`.
pub(crate) fn gq_edge_name(cypher: &str) -> String {
    if cypher.chars().any(|c| c.is_ascii_lowercase()) {
        return lower_first(cypher);
    }
    let mut out = String::new();
    for (i, part) in cypher.split('_').filter(|p| !p.is_empty()).enumerate() {
        let lower = part.to_ascii_lowercase();
        if i == 0 {
            out.push_str(&lower);
        } else {
            out.push_str(&upper_first(&lower));
        }
    }
    out
}

fn cypher_hops(p: &Pair<Rule>) -> String {
    let text = p.as_str().trim_start_matches('*');
    let (lo, hi) = match text.split_once("..") {
        Some((a, b)) => (a.trim(), b.trim()),
        None => (text.trim(), text.trim()),
    };
    let lo = if lo.is_empty() { "1" } else { lo };
    format!("{{{lo},{hi}}}")
}

/// `$a -e-> $b`, `$a <-e- $b`, `$a -e- $b` and Cypher's `-[:E]->`: a parse
/// error whose fix is the triple.
fn arrow(c: Pair<Rule>) -> Refusal {
    let input = input_of(&c);
    let span = span_of(&c);
    let mut vars = Vec::new();
    let mut open = "";
    let mut close = "";
    let mut edge = String::new();
    let mut bounds = String::new();
    let mut binding = String::new();
    for part in c.into_inner() {
        match part.as_rule() {
            Rule::variable => vars.push(part.as_str()),
            Rule::arrow_open => open = part.as_str(),
            Rule::arrow_close => close = part.as_str(),
            Rule::edge_binding => binding = part.as_str().replace(' ', ""),
            Rule::edge_sel => edge = part.as_str().to_string(),
            Rule::traversal_bounds => bounds = part.as_str().to_string(),
            Rule::cypher_rel_body => {
                for q in part.into_inner() {
                    match q.as_rule() {
                        Rule::ident => binding = format!("${}:", q.as_str()),
                        Rule::cypher_name => edge = gq_edge_name(q.as_str()),
                        Rule::cypher_hops => bounds = cypher_hops(&q),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    let (a, b) = (vars[0], vars[1]);
    let fix = match (open, close) {
        ("-", "->") => format!("{a} {binding}{edge}{bounds} {b}"),
        ("<-", "-") => format!("{b} {binding}{edge}{bounds} {a}"),
        _ => format!("{a} {binding}<{edge}>{bounds} {b}"),
    };
    if edge.is_empty() {
        return refusal_note(
            input,
            Q007,
            "a traversal is a triple: the source, the edge and the target, with no arrow",
            span,
            format!("{a} <edge> {b}"),
        );
    }
    refusal(
        input,
        Q007,
        "a traversal is a triple: the source, the edge and the target, with no arrow",
        span,
        vec![edit(span.0, span.1, fix)],
        MACHINE,
    )
}

/// Cypher's `(a:Person)-[:KNOWS]->(b)`: the bindings and triples it means.
fn cypher_pattern(c: Pair<Rule>) -> Refusal {
    let input = input_of(&c);
    let span = span_of(&c);
    let mut out: Vec<String> = Vec::new();
    let mut nodes: Vec<String> = Vec::new();
    let mut rels: Vec<(String, String, String, String)> = Vec::new();
    let mut anon = 0;
    for part in c.into_inner() {
        match part.as_rule() {
            Rule::cypher_node | Rule::cypher_typed_node => {
                let mut name = None;
                let mut ty = None;
                let mut props = Vec::new();
                for q in part.into_inner() {
                    match q.as_rule() {
                        Rule::ident => name = Some(q.as_str().to_string()),
                        Rule::cypher_name => ty = Some(q.as_str().to_string()),
                        Rule::cypher_prop => props.push(token_text(&q).trim().to_string()),
                        _ => {}
                    }
                }
                let name = name.unwrap_or_else(|| {
                    anon += 1;
                    format!("n{anon}")
                });
                match (ty, props.is_empty()) {
                    (Some(t), true) => out.push(format!("${name}: {t}")),
                    (Some(t), false) => {
                        out.push(format!("${name}: {t} {{ {} }}", props.join(", ")))
                    }
                    (None, _) => {}
                }
                nodes.push(name);
            }
            Rule::cypher_rel => {
                let mut open = String::new();
                let mut close = String::new();
                let mut edge = String::new();
                let mut hops = String::new();
                for q in part.into_inner() {
                    match q.as_rule() {
                        Rule::arrow_open => open = q.as_str().to_string(),
                        Rule::arrow_close => close = q.as_str().to_string(),
                        Rule::cypher_rel_body => {
                            for r in q.into_inner() {
                                match r.as_rule() {
                                    Rule::cypher_name => edge = gq_edge_name(r.as_str()),
                                    Rule::cypher_hops => hops = cypher_hops(&r),
                                    _ => {}
                                }
                            }
                        }
                        _ => {}
                    }
                }
                rels.push((open, close, edge, hops));
            }
            _ => {}
        }
    }
    let message = "a graph pattern in GQ is bindings and triples over `$` variables: `$a: Person, $a knows $b`";
    for (i, (open, close, edge, hops)) in rels.iter().enumerate() {
        if edge.is_empty() {
            return refusal_note(input, Q014, message, span, "$a: Type, $a <edge> $b");
        }
        let (a, b) = (&nodes[i], &nodes[i + 1]);
        out.push(match (open.as_str(), close.as_str()) {
            ("-", "->") => format!("${a} {edge}{hops} ${b}"),
            ("<-", "-") => format!("${b} {edge}{hops} ${a}"),
            _ => format!("${a} <{edge}>{hops} ${b}"),
        });
    }
    refusal(
        input,
        Q014,
        message,
        span,
        vec![edit(span.0, span.1, out.join(", "))],
        MACHINE,
    )
}

fn list_to_rows(c: Pair<Rule>) -> Refusal {
    let input = input_of(&c);
    let span = span_of(&c);
    let first = c.clone().into_inner().next().unwrap();
    let written = match first.as_rule() {
        Rule::kw_for => "`for $x in …`",
        Rule::kw_unwind => "`unwind … as $x`",
        _ => "`let … in …`",
    };
    let message = format!(
        "{written} is not GQ: `let` names one value and `from` draws rows from a relation; a list has no row form"
    );
    let parts: Vec<Pair<Rule>> = c.clone().into_inner().collect();
    // `let … in rel` is always over a relation (section 3: the fix is
    // `from rel`); `for $x in` over an inline read too.
    let rel = parts
        .iter()
        .find(|p| p.as_rule() == Rule::inline_read)
        .or_else(|| {
            (first.as_rule() == Rule::kw_let)
                .then(|| parts.iter().rev().find(|p| p.as_rule() == Rule::expr))
                .flatten()
        });
    if let Some(rel) = rel {
        return refusal(
            input,
            Q012,
            message,
            span,
            vec![edit(
                span.0,
                span.1,
                format!("from {}", token_text(rel).trim()),
            )],
            REVIEW,
        );
    }
    // Over a list there is no row form, and the parser cannot tell a
    // relation from a list: both readings are printed.
    match parts.iter().find(|p| p.as_rule() == Rule::expr) {
        Some(l) => {
            let l = token_text(l).trim();
            refusal_note(
                input,
                Q012,
                message,
                span,
                format!("`from {l}` for its rows, or the test `$x.<property> in {l}` for a list"),
            )
        }
        None => refusal_note(input, Q012, message, span, "from <relation>"),
    }
}

fn traversal(pair: Pair<Rule>) -> R<Traversal> {
    let mut inner = pair.into_inner();
    let src = inner.next().unwrap().as_str()[1..].to_string();
    let mut next = inner.next().unwrap();
    let mut edge_binding = None;
    if next.as_rule() == Rule::edge_binding {
        edge_binding = Some(next.into_inner().next().unwrap().as_str()[1..].to_string());
        next = inner.next().unwrap();
    }
    let (selector, undirected) = match next.as_rule() {
        Rule::undirected_edge => (edge_selector(next.into_inner().next().unwrap())?, true),
        _ => (edge_selector(next)?, false),
    };
    let mut min_hops = 1;
    let mut max_hops = Some(1);
    let mut next = inner.next().unwrap();
    if next.as_rule() == Rule::traversal_bounds {
        let input = input_of(&next);
        let bounds = span_of(&next);
        let (min, max) = parse_traversal_bounds(next).map_err(into_diagnostic)?;
        // `knows{1,1}` is the single hop `knows`: lint names the range
        // (`L218`) with its removal as the fix.
        if (min, max) == (1, Some(1)) {
            let end = input[..bounds.1].trim_end().len();
            respelled("L218", input, (bounds.0, end), String::new());
        }
        min_hops = min;
        max_hops = max;
        next = inner.next().unwrap();
    }
    Ok(Traversal {
        src,
        selector,
        dst: next.as_str()[1..].to_string(),
        min_hops,
        max_hops,
        undirected,
        edge_binding,
    })
}

fn edge_selector(pair: Pair<Rule>) -> R<EdgeSelector> {
    crate::stack::deep(|| match pair.as_rule() {
        Rule::edge_group_rec => {
            let input = input_of(&pair);
            let name = pair.clone().into_inner().next().unwrap();
            Err(refusal(
                input,
                Q012,
                "a group of one edge name is that name; an alternation is `(a | b)`",
                span_of(&pair),
                vec![edit(
                    pair.as_span().start(),
                    tend(input, &pair),
                    name.as_str(),
                )],
                MACHINE,
            ))
        }
        Rule::edge_sel | Rule::edge_alternation => edge_selector(pair.into_inner().next().unwrap()),
        Rule::edge_wildcard => Ok(EdgeSelector::Wildcard),
        Rule::edge_alternatives => Ok(EdgeSelector::Alternation(
            pair.into_inner().map(edge_name).collect::<R<Vec<_>>>()?,
        )),
        _ => Ok(EdgeSelector::Named(edge_name(pair)?)),
    })
}

fn edge_name(pair: Pair<Rule>) -> R<String> {
    match pair.as_rule() {
        Rule::catalogue_edge | Rule::edge_ident => Ok(pair.as_str().to_string()),
        Rule::quoted_edge_rec => Err(quoted_edge(&pair)),
        _ => parse_edge_name(pair).map_err(into_diagnostic),
    }
}

/// `Q012` for a quoted edge name: an edge has one spelling, its triple
/// spelling written bare. A quoted reserved word names an edge a schema
/// declared before the rule; it is reached through an edge binding until
/// the schema renames it.
fn quoted_edge(pair: &Pair<Rule>) -> Refusal {
    let input = input_of(pair);
    let span = span_of(pair);
    let lit = pair
        .clone()
        .into_inner()
        .next()
        .expect("grammar: a quoted name");
    let name = parse_string_lit(&lit).unwrap_or_default();
    let bare = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    let reserved = crate::schema::parser::RESERVED_WORDS.contains(&name.as_str());
    if bare && !reserved {
        return refusal(
            input,
            Q012,
            format!("an edge name is written bare: `{name}`, not `\"{name}\"`"),
            span,
            vec![edit(span.0, span.1, name)],
            MACHINE,
        );
    }
    let declared = upper_first(&name);
    refusal_note(
        input,
        Q012,
        format!(
            "an edge name is written bare, and `{name}` is a reserved word, which names no edge: bind its edges with `$k: {declared}` until the schema renames it under `@rename_from`"
        ),
        span,
        format!("$k: {declared}"),
    )
}

fn into_diagnostic(error: CompilerError) -> Refusal {
    compiler_error_to_diagnostic(error, Position::at("", 0)).into()
}

fn inline_read(pair: Pair<Rule>) -> R<ReadBody> {
    let input = input_of(&pair);
    let body = pair.into_inner().next().unwrap();
    if body.as_rule() == Rule::matchless_read_rec {
        let elements: Vec<Pair<Rule>> = body
            .clone()
            .into_inner()
            .filter(|p| p.as_rule() == Rule::element)
            .collect();
        let start = elements.first().unwrap().as_span().start();
        let end = input[..elements.last().unwrap().as_span().end()]
            .trim_end()
            .len();
        return Err(refusal(
            input,
            Q020,
            "an inline read begins with `match { … }`, as every read does",
            span_of(&body),
            vec![edit(start, start, "match { "), edit(end, end, " }")],
            MACHINE,
        ));
    }
    read_body(body)
}

fn relation(pair: Pair<Rule>) -> R<RelExpr> {
    let r = pair.into_inner().next().unwrap();
    match r.as_rule() {
        Rule::inline_read => Ok(RelExpr::Inline(Box::new(inline_read(r)?))),
        Rule::call => Ok(RelExpr::Call(call(r)?)),
        Rule::variable => Ok(RelExpr::Variable(r.as_str()[1..].to_string())),
        other => unreachable!("grammar: relation_expr holds no {other:?}"),
    }
}

fn call(pair: Pair<Rule>) -> R<Call> {
    let span = pair.as_span();
    // `ranges` holds each option's name, in order: where a fix of the name
    // writes.
    let mut at = SourceSpan::of(span.get_input(), span.start(), span.end());
    let mut name = String::new();
    let mut args = Vec::new();
    let mut options = Vec::new();
    for part in pair.into_inner() {
        match part.as_rule() {
            Rule::call_name => name = part.as_str().to_string(),
            Rule::call_args => {
                missing_commas(&part, "a call's arguments")?;
                let items: Vec<Pair<Rule>> = part
                    .clone()
                    .into_inner()
                    .filter(|a| matches!(a.as_rule(), Rule::positional | Rule::call_option))
                    .collect();
                let first_option = items.iter().position(|a| a.as_rule() == Rule::call_option);
                if first_option
                    .is_some_and(|o| items[o..].iter().any(|a| a.as_rule() == Rule::positional))
                {
                    return Err(mixed_args(&part, &items));
                }
                for a in items {
                    match a.as_rule() {
                        Rule::positional => {
                            let v = a.into_inner().next().unwrap();
                            args.push(match v.as_rule() {
                                Rule::inline_read => Arg::Inline(Box::new(inline_read(v)?)),
                                // A scalar type name, `cast`'s target.
                                Rule::type_arg => Arg::Expr(Expr::Ident(v.as_str().to_string())),
                                _ => Arg::Expr(expr(v)?),
                            });
                        }
                        _ => {
                            let mut kv = a.into_inner();
                            let key = kv.next().unwrap();
                            at.ranges.push(span_of(&key));
                            let key = key.as_str().to_string();
                            let value = kv.next().unwrap();
                            // A whole option value may be a bare word, the
                            // option's enumerated value (`terms($q, mode: any)`,
                            // section 7's `option`).
                            let value = match lone(&value, Rule::bare_name_rec) {
                                Some(word) => Expr::Ident(word.as_str().to_string()),
                                None => expr(value)?,
                            };
                            options.push((key, value));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Ok(Call {
        name,
        args,
        options,
        at,
    })
}

/// An option before a positional argument: the positionals first, in order,
/// then the options.
fn mixed_args(list: &Pair<Rule>, items: &[Pair<Rule>]) -> Refusal {
    let input = input_of(list);
    let span = span_of(list);
    let (pos, opts): (Vec<&Pair<Rule>>, Vec<&Pair<Rule>>) =
        items.iter().partition(|p| p.as_rule() == Rule::positional);
    let text: Vec<&str> = pos
        .iter()
        .chain(opts.iter())
        .map(|p| token_text(p).trim())
        .collect();
    refusal(
        input,
        Q005,
        "a call's positional arguments come first, then its `name: value` options",
        span,
        vec![edit(span.0, span.1, text.join(", "))],
        MACHINE,
    )
}

fn agg_func(name: &str) -> AggFunc {
    match name {
        "count" => AggFunc::Count,
        "sum" => AggFunc::Sum,
        "avg" => AggFunc::Avg,
        "min" => AggFunc::Min,
        "collect" => AggFunc::Collect,
        "stddev" => AggFunc::Stddev,
        "percentile" => AggFunc::Percentile,
        _ => AggFunc::Max,
    }
}

fn comp_op(op: &str) -> CompOp {
    match op {
        "=" => CompOp::Eq,
        "!=" => CompOp::Ne,
        ">" => CompOp::Gt,
        "<" => CompOp::Lt,
        ">=" => CompOp::Ge,
        _ => CompOp::Le,
    }
}

fn expr(pair: Pair<Rule>) -> R<Expr> {
    crate::stack::deep(|| {
        let input = input_of(&pair);
        match pair.as_rule() {
            Rule::expr => expr(pair.into_inner().next().unwrap()),
            Rule::or_expr | Rule::and_expr => {
                let is_or = pair.as_rule() == Rule::or_expr;
                let mut operands = pair
                    .into_inner()
                    .filter(|p| !matches!(p.as_rule(), Rule::kw_and | Rule::kw_or));
                let first = expr(operands.next().unwrap())?;
                operands.try_fold(first, |left, right| {
                    let right = Box::new(expr(right)?);
                    Ok(if is_or {
                        Expr::Or(Box::new(left), right)
                    } else {
                        Expr::And(Box::new(left), right)
                    })
                })
            }
            Rule::not_expr => {
                let mut parts = pair.into_inner();
                let first = parts.next().unwrap();
                if first.as_rule() == Rule::not_block_rec {
                    let kw = first.clone().into_inner().next().unwrap();
                    let end = kw.as_span().end();
                    return Err(refusal(
                        input,
                        Q012,
                        "`not { … }` is written `not exists { … }`",
                        span_of(&first),
                        vec![edit(end, end, " exists")],
                        MACHINE,
                    ));
                }
                if first.as_rule() == Rule::kw_not {
                    Ok(Expr::Not(Box::new(expr(parts.next().unwrap())?)))
                } else {
                    expr(first)
                }
            }
            Rule::comparison => comparison(pair),
            Rule::sum | Rule::product => arithmetic(input, pair),
            Rule::unary => {
                let mut parts = pair.into_inner();
                let first = parts.next().unwrap();
                if first.as_rule() == Rule::unary_minus {
                    let operand = parts.next().unwrap();
                    let negated = expr(operand.clone())?;
                    Ok(Expr::Neg(Box::new(negated)))
                } else {
                    expr(first)
                }
            }
            Rule::operand => operand(pair),
            other => unreachable!("grammar: no expression rule {other:?}"),
        }
    })
}

fn comparison(pair: Pair<Rule>) -> R<Expr> {
    crate::stack::deep(|| {
        let input = input_of(&pair);
        let span = (pair.as_span().start(), tend(input, &pair));
        let parts: Vec<Pair<Rule>> = pair.into_inner().collect();
        let left_pair = parts[0].clone();
        let left_source = token_text(&left_pair).trim().to_string();
        let Some(op) = parts.get(1).cloned() else {
            return expr(left_pair);
        };
        let whole = |text: String, message: &str, code: QueryCode, app: Applicability| -> R<Expr> {
            Err(refusal(
                input,
                code,
                message.to_string(),
                span,
                vec![edit(span.0, span.1, text)],
                app,
            ))
        };
        match op.as_rule() {
            Rule::comp_op => {
                let right_pair = parts[2].clone();
                if let Some(chain) = parts.get(3).filter(|p| p.as_rule() == Rule::chained_rec) {
                    let mut terms = vec![format!(
                        "{left_source} {} {}",
                        op.as_str(),
                        token_text(&right_pair).trim()
                    )];
                    let mut prev = token_text(&right_pair).trim().to_string();
                    let items: Vec<Pair<Rule>> = chain.clone().into_inner().collect();
                    for pair in items.chunks(2) {
                        let r = token_text(&pair[1]).trim().to_string();
                        terms.push(format!("{prev} {} {r}", pair[0].as_str()));
                        prev = r;
                    }
                    // Parenthesized: the comparison may be the operand of a
                    // `not`, which binds tighter than `and`.
                    return whole(
                        format!("({})", terms.join(" and ")),
                        "a comparison is not chained; write each with `and` (a chained `<` … `>` would read as an undirected traversal)",
                        Q012,
                        MACHINE,
                    );
                }
                let right_source = token_text(&right_pair).trim().to_string();
                let ranges = vec![written_range(&left_pair), written_range(&right_pair)];
                Ok(Expr::Compare {
                    op: comp_op(op.as_str()),
                    left: Box::new(expr(left_pair)?),
                    right: Box::new(expr(right_pair)?),
                    at: SourceSpan {
                        operands: vec![left_source.clone(), right_source],
                        ranges,
                        ..SourceSpan::of(input, span.0, span.1)
                    },
                })
            }
            Rule::kw_in => {
                let list = parts[2].clone();
                if list.as_rule() == Rule::in_paren_rec {
                    let items: Vec<&str> = list
                        .clone()
                        .into_inner()
                        .map(|p| token_text(&p).trim())
                        .collect();
                    let (s, e) = span_of(&list);
                    return Err(refusal(
                        input,
                        Q014,
                        "a list is written in brackets, `[a, b]`",
                        span,
                        vec![edit(s, e, format!("[{}]", items.join(", ")))],
                        MACHINE,
                    ));
                }
                let list_source = token_text(&list).trim().to_string();
                let mut ranges = vec![written_range(&left_pair), written_range(&list)];
                // A written list's elements, each a range of its own; the checker
                // reads them only when the list operand is that literal.
                if let Some(items) = list
                    .clone()
                    .into_inner()
                    .flatten()
                    .find(|p| matches!(p.as_rule(), Rule::list_lit | Rule::value_list))
                {
                    ranges.extend(items.into_inner().map(|item| written_range(&item)));
                }
                Ok(Expr::In {
                    needle: Box::new(expr(left_pair)?),
                    list: Box::new(expr(list)?),
                    at: SourceSpan {
                        operands: vec![left_source.clone(), list_source],
                        ranges,
                        ..SourceSpan::of(
                            input,
                            span.0,
                            span.0 + input[span.0..span.1].trim_end().len(),
                        )
                    },
                })
            }
            Rule::regex_rec => Err(refusal_note(
                input,
                Q014,
                "`=~` is not GQ; the string registry rows are `contains` and `starts_with`, and a lexical search is `match_terms`",
                span,
                format!("contains({left_source}, \"…\")"),
            )),
            Rule::not_in_rec => {
                let right = op.clone().into_inner().nth(2).unwrap();
                whole(
                    format!("not {left_source} in {}", token_text(&right).trim()),
                    "`not` comes before the comparison: `not x in list`",
                    Q014,
                    MACHINE,
                )
            }
            Rule::between_rec => {
                let mut b = op.clone().into_inner();
                let lo = token_text(&b.nth(1).unwrap()).trim().to_string();
                let hi = token_text(&b.nth(1).unwrap()).trim().to_string();
                // Parenthesized: the comparison may be the operand of a `not`.
                whole(
                    format!("({left_source} >= {lo} and {left_source} <= {hi})"),
                    "`between` is SQL's; GQ writes the two comparisons",
                    Q014,
                    MACHINE,
                )
            }
            Rule::like_rec => {
                let pat = op.clone().into_inner().nth(1).unwrap();
                let text = token_text(&pat).trim();
                let inner = text
                    .strip_prefix('"')
                    .and_then(|t| t.strip_suffix('"'))
                    .or_else(|| text.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')))
                    .filter(|t| !t.contains(['"', '\\']));
                let fix = inner.and_then(|t| {
                    let body = t.trim_start_matches('%').trim_end_matches('%');
                    if body.contains('%') || body.contains('_') {
                        return None;
                    }
                    match (t.starts_with('%'), t.ends_with('%')) {
                        (true, true) => Some(format!("contains({left_source}, \"{body}\")")),
                        (false, true) => Some(format!("starts_with({left_source}, \"{body}\")")),
                        _ => None,
                    }
                });
                match fix {
                    Some(f) => whole(
                        f,
                        "`like` is SQL's; the string registry rows are `contains` and `starts_with`",
                        Q014,
                        MACHINE,
                    ),
                    None => Err(refusal_note(
                        input,
                        Q014,
                        "`like` is SQL's; the string registry rows are `contains` and `starts_with`",
                        span,
                        format!("contains({left_source}, \"…\")"),
                    )),
                }
            }
            Rule::starts_with_words_rec => {
                let mut w = op.clone().into_inner();
                let word = w.next().unwrap().as_str().to_ascii_lowercase();
                let right = token_text(&w.nth(1).unwrap()).trim().to_string();
                let func = if word == "ends" {
                    "ends_with"
                } else {
                    "starts_with"
                };
                whole(
                    format!("{func}({left_source}, {right})"),
                    &format!("`{word} with` is Cypher's; GQ calls `{func}`"),
                    Q014,
                    if func == "ends_with" { REVIEW } else { MACHINE },
                )
            }
            Rule::infix_string_op => Ok(Expr::InfixString {
                op: if op.as_str() == "contains" {
                    InfixStringOp::Contains
                } else {
                    InfixStringOp::StartsWith
                },
                left: Box::new(expr(left_pair)?),
                right: Box::new(expr(parts[2].clone())?),
                at: SourceSpan {
                    operands: vec![
                        left_source.to_string(),
                        token_text(&parts[2]).trim().to_string(),
                    ],
                    ..SourceSpan::of(
                        input,
                        span.0,
                        span.0 + input[span.0..span.1].trim_end().len(),
                    )
                },
            }),
            _ => Ok(Expr::IsNull {
                expr: Box::new(expr(left_pair)?),
                negated: op.into_inner().any(|k| k.as_rule() == Rule::kw_not),
            }),
        }
    })
}

fn arithmetic(input: &str, pair: Pair<Rule>) -> R<Expr> {
    crate::stack::deep(|| {
        let span = (pair.as_span().start(), tend(input, &pair));
        let parts: Vec<Pair<Rule>> = pair.into_inner().collect();
        let mut it = parts.into_iter();
        let first = it.next().unwrap();
        let mut left = expr(first)?;
        // The start of the `||` run the left operand ends, if it is one:
        // `a || b || c` is one `concat` over the run (section 3).
        let mut run: Option<usize> = None;
        while let Some(op) = it.next() {
            let right_pair = it.next().unwrap();
            let right_end = tend(input, &right_pair);
            let right = expr(right_pair)?;
            if op.as_str() == "||" {
                let mut args = if run.is_some()
                    && let Expr::Call(c) = &mut left
                {
                    std::mem::take(&mut c.args)
                } else {
                    vec![Arg::Expr(std::mem::replace(
                        &mut left,
                        Expr::Literal(Literal::Null),
                    ))]
                };
                args.push(Arg::Expr(right));
                let start = *run.get_or_insert(span.0);
                let call = Call {
                    name: "concat".into(),
                    args,
                    options: Vec::new(),
                    at: SourceSpan::of(input, start, right_end),
                };
                left = Expr::Call(call);
                // The run's latest extent replaces the earlier record; the
                // run is refused with its `concat` (`second_spelling`) when
                // its declaration is built.
                RESPELLINGS.with(|r| {
                    r.borrow_mut()
                        .retain(|x| !(x.code == "L213" && x.start == start && x.end <= right_end))
                });
                respelled("L213", input, (start, right_end), print::expr(&left));
                continue;
            }
            run = None;
            let op = match op.as_str() {
                "+" => ArithOp::Add,
                "-" => ArithOp::Sub,
                "*" => ArithOp::Mul,
                "/" => ArithOp::Div,
                _ => ArithOp::Rem,
            };
            left = Expr::Arith {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    })
}

/// A bare name in operand position: refused at the word, with a guess at
/// what was meant when the declaration gives one.
fn bare_name(word: Pair<Rule>) -> Refusal {
    let input = input_of(&word);
    let span = span_of(&word);
    let w = word.as_str();
    let fixed: Option<(&str, &str)> = match w {
        "where" | "filter" => Some((
            "drop it: a test is an element of the `match` list, written as it is",
            "",
        )),
        "distinct" => None,
        _ => None,
    };
    if let Some((message, replacement)) = fixed {
        let (s, e) = with_trailing_ws(input, span.0, span.1);
        return refusal(
            input,
            Q014,
            format!("`{w}` is not GQ; {message}"),
            span,
            vec![edit(s, e, replacement)],
            MACHINE,
        );
    }
    if w == "as" {
        return refusal_note(
            input,
            Q014,
            "`as` names a return item's column (`<item> as $name`); a binding names its variable with `$`, `$p: Person`",
            span,
            "remove it",
        );
    }
    // The stage that adds each: paging is stage P, `returning` the writes
    // RFC's stage W1.
    let later = match w {
        "offset" | "skip" => Some("paging"),
        "returning" => Some("a write's returned rows"),
        _ => None,
    };
    if let Some(later) = later {
        return refusal_note(
            input,
            Q015,
            format!("`{w}` is {later}, which this release does not support yet"),
            span,
            "remove it",
        );
    }
    // A name the declaration binds is read as `$w` before a guess at a
    // property of its one binding.
    let (bound, single) = with_ctx(|c| {
        (
            c.vars.contains(w),
            (c.bindings.len() == 1).then(|| c.bindings[0].0.clone()),
        )
    });
    let message = format!(
        "`{w}` is a bare name, which is not a value in a read: a property is `$x.{w}`, a parameter or a return alias `${w}`, a string `\"{w}\"`"
    );
    if bound {
        return refusal(
            input,
            Q024,
            message,
            span,
            vec![edit(span.0, span.0, "$")],
            REVIEW,
        );
    }
    if let Some(v) = single {
        return refusal(
            input,
            Q024,
            message,
            span,
            vec![edit(span.0, span.0, format!("${v}."))],
            REVIEW,
        );
    }
    refusal_note(input, Q024, message, span, format!("$x.{w}"))
}

fn operand(pair: Pair<Rule>) -> R<Expr> {
    crate::stack::deep(|| {
        let input = input_of(&pair);
        let inner = pair.into_inner().next().unwrap();
        let span = span_of(&inner);
        match inner.as_rule() {
            Rule::expr => expr(inner),
            Rule::block_value => {
                let at = source_span(&inner);
                let mut func = None;
                let mut arg = None;
                let mut fraction = None;
                let mut pattern = Pattern::default();
                for part in inner.into_inner() {
                    match part.as_rule() {
                        Rule::agg_name => func = Some(BlockFunc::Agg(agg_func(part.as_str()))),
                        Rule::kw_exists => func = Some(BlockFunc::Exists),
                        Rule::expr if arg.is_none() => arg = Some(Box::new(expr(part)?)),
                        Rule::expr => fraction = Some(Box::new(expr(part)?)),
                        Rule::block_body => pattern = block_pattern(&part)?,
                        _ => {}
                    }
                }
                Ok(Expr::Block(Box::new(Block {
                    func: func.unwrap(),
                    arg,
                    fraction,
                    pattern,
                    at,
                })))
            }
            Rule::agg_distinct => {
                let mut parts = inner.into_inner();
                let func = agg_func(parts.next().unwrap().as_str());
                let mut exprs = parts.filter(|p| p.as_rule() == Rule::expr);
                let arg = exprs.next().unwrap();
                let fraction = exprs.next().map(expr).transpose()?.map(Box::new);
                Ok(Expr::AggDistinct {
                    func,
                    arg: Box::new(expr(arg)?),
                    fraction,
                })
            }
            Rule::count_star_rec => {
                let name = inner.clone().into_inner().next().unwrap();
                Err(match first_binding() {
                    Some(v) => refusal(
                        input,
                        Q014,
                        format!(
                            "`{}(*)` is SQL's; an aggregate names what it counts",
                            name.as_str()
                        ),
                        span,
                        vec![edit(span.0, span.1, format!("{}(${v})", name.as_str()))],
                        REVIEW,
                    ),
                    None => refusal_note(
                        input,
                        Q014,
                        "`count(*)` is SQL's; an aggregate names what it counts",
                        span,
                        "count($x)",
                    ),
                })
            }
            Rule::case_expr => {
                // `case [x] when v then a … [else e] end` is nested `if`,
                // `if(x = v, a, …)` for the simple form, a missing `else`
                // meaning `null` (section 3).
                let mut subject = None;
                let mut arms: Vec<(Expr, Expr, SourceSpan)> = Vec::new();
                let mut otherwise = None;
                let parts: Vec<Pair<Rule>> = inner.clone().into_inner().collect();
                let mut i = 0;
                while i < parts.len() {
                    match parts[i].as_rule() {
                        Rule::kw_when => {
                            let (v, a) = (parts[i + 1].clone(), parts[i + 3].clone());
                            let at = SourceSpan::of(input, span_of(&v).0, tend(input, &v));
                            arms.push((expr(v)?, expr(a)?, at));
                            i += 4;
                        }
                        Rule::kw_else => {
                            otherwise = Some(expr(parts[i + 1].clone())?);
                            i += 2;
                        }
                        Rule::expr => {
                            subject = Some(expr(parts[i].clone())?);
                            i += 1;
                        }
                        _ => i += 1,
                    }
                }
                let mut out = otherwise.unwrap_or(Expr::Literal(Literal::Null));
                for (v, a, at) in arms.into_iter().rev() {
                    let condition = match &subject {
                        Some(x) => Expr::Compare {
                            op: CompOp::Eq,
                            left: Box::new(x.clone()),
                            right: Box::new(v),
                            at,
                        },
                        None => v,
                    };
                    out = Expr::Call(Call {
                        name: "if".into(),
                        args: vec![Arg::Expr(condition), Arg::Expr(a), Arg::Expr(out)],
                        options: Vec::new(),
                        at: SourceSpan::of(input, span.0, span.1),
                    });
                }
                respelled("L212", input, span, print::expr(&out));
                Ok(out)
            }
            Rule::literal => Ok(Expr::Literal(literal(inner)?)),
            Rule::value_list => {
                let mut at = source_span(&inner);
                let mut elements = Vec::new();
                for item in inner.into_inner() {
                    at.ranges.push(written_range(&item));
                    let element = item.into_inner().next().expect("grammar: a list item");
                    elements.push(match element.as_rule() {
                        Rule::variable => Expr::Variable(element.as_str()[1..].to_string()),
                        _ => Expr::Literal(list_value(element)?),
                    });
                }
                Ok(Expr::List { elements, at })
            }
            Rule::type_prop_rec => {
                let mut parts = inner.clone().into_inner();
                let ty = parts.next().unwrap().as_str();
                let prop = parts.next().unwrap().as_str();
                let message = format!(
                    "`{ty}.{prop}` reads a property through a type; GQ reads it through the bound variable"
                );
                Err(match binding_of_type(ty) {
                    Some(v) => refusal(
                        input,
                        Q014,
                        message,
                        span,
                        vec![edit(span.0, span.1, format!("${v}.{prop}"))],
                        MACHINE,
                    ),
                    None => {
                        refusal_note(input, Q014, message, span, format!("$x: {ty} … $x.{prop}"))
                    }
                })
            }
            Rule::call => Ok(Expr::Call(call(inner)?)),
            Rule::keyword_call_rec => {
                let head = inner.clone().into_inner().next().unwrap();
                let word = head.as_str();
                let args: Vec<Pair<Rule>> = inner
                    .clone()
                    .into_inner()
                    .filter(|p| p.as_rule() == Rule::call_args)
                    .flat_map(|a| a.into_inner())
                    .collect();
                if word == "exists" && args.len() == 1 && args[0].as_rule() == Rule::positional {
                    return Err(refusal(
                        input,
                        Q019,
                        "`exists(x)` is Cypher's property test; a registry row is never named `exists`, and the test is `x is not null`",
                        span,
                        vec![edit(
                            span.0,
                            span.1,
                            format!("(({}) is not null)", token_text(&args[0]).trim()),
                        )],
                        MACHINE,
                    ));
                }
                let positional: Vec<&str> = args
                    .iter()
                    .filter(|a| a.as_rule() == Rule::positional)
                    .map(|a| token_text(a).trim())
                    .collect();
                // A call binds as one expression. Preserve both that boundary
                // and each argument's boundary across the change of precedence.
                if matches!(word, "and" | "or" | "in")
                    && let [left, right] = positional.as_slice()
                    && args.len() == 2
                {
                    return Err(refusal(
                        input,
                        Q019,
                        format!(
                            "`{word}` is a reserved word, and a call is never named one; `{word}` is written between its operands"
                        ),
                        span,
                        vec![edit(span.0, span.1, format!("(({left}) {word} ({right}))"))],
                        MACHINE,
                    ));
                }
                Err(refusal_note(
                    input,
                    Q019,
                    format!("`{word}` is a keyword, and a call is never named one"),
                    span,
                    keyword_form(word),
                ))
            }
            Rule::prop_method_rec => {
                let head = inner.clone().into_inner().next().unwrap();
                let mut hp = head.clone().into_inner();
                let var = hp.next().unwrap().as_str();
                let method = hp.next().unwrap().as_str();
                let edge = inner
                    .clone()
                    .into_inner()
                    .filter(|p| p.as_rule() == Rule::call_args)
                    .flat_map(|a| a.into_inner())
                    .collect::<Vec<_>>();
                let message =
                    "a traversal is a triple, `$a edge $b`, not a method call on a variable";
                let edge_name = match edge.as_slice() {
                    [one] => lone(
                        &one.clone().into_inner().next().unwrap(),
                        Rule::bare_name_rec,
                    )
                    .map(|w| w.as_str().to_string())
                    .or_else(|| {
                        let t = token_text(one).trim();
                        (t.starts_with('"') && t.ends_with('"') && t.len() > 2)
                            .then(|| gq_edge_name(&t[1..t.len() - 1]))
                    }),
                    _ => None,
                };
                let to = fresh_name("x");
                let triple = edge_name.and_then(|e| match method {
                    "out" | "outE" => Some(format!("{var} {e} ${to}")),
                    "in" | "inE" => Some(format!("${to} {e} {var}")),
                    "both" | "bothE" => Some(format!("{var} <{e}> ${to}")),
                    _ => None,
                });
                Err(match triple {
                    Some(t) => refusal(
                        input,
                        Q014,
                        message,
                        span,
                        vec![edit(span.0, span.1, t)],
                        REVIEW,
                    ),
                    None => refusal_note(input, Q014, message, span, "$a <edge> $b"),
                })
            }
            Rule::prop_chain_rec => Err(refusal_note(
                input,
                Q014,
                "a property path through an edge is a triple in `match`, then a property of its target",
                span,
                "match { …, $p <edge> $q } return { $q.<property> }",
            )),
            Rule::prop_star_rec => {
                let var = inner.clone().into_inner().next().unwrap();
                Err(refusal(
                    input,
                    Q014,
                    "`$x.*` is not GQ; returning the node returns its properties",
                    span,
                    vec![edit(span.0, span.1, var.as_str())],
                    MACHINE,
                ))
            }
            Rule::prop_access => {
                let mut parts = inner.into_inner();
                let variable = parts.next().unwrap().as_str()[1..].to_string();
                let property = parts.next().unwrap().as_str().to_string();
                Ok(Expr::Prop { variable, property })
            }
            Rule::meta_field => Ok(Expr::Meta(inner.as_str()[1..].to_string())),
            Rule::variable => Ok(Expr::Variable(inner.as_str()[1..].to_string())),
            // `null` is a literal wherever its context fixes its type; the type
            // checker refuses it where nothing does, and a comparison with it.
            Rule::reserved_property if inner.as_str() == "null" => Ok(Expr::Literal(Literal::Null)),
            Rule::reserved_property => Err(diagnostic_at(
                Q005,
                format!(
                    "`{}` is a reserved word; a property of that name is written `$p.{}`",
                    inner.as_str(),
                    inner.as_str()
                ),
                &inner,
            )
            .into()),
            Rule::bare_name_rec => {
                if with_ctx(|c| c.allow_bare) {
                    Ok(Expr::Ident(inner.as_str().to_string()))
                } else {
                    Err(bare_name(inner))
                }
            }
            other => unreachable!("grammar: operand holds no {other:?}"),
        }
    })
}

/// The form a keyword written as a call's name is used in, the fix a
/// `Q019` prints.
fn keyword_form(word: &str) -> String {
    match word {
        "let" => "let $x = <value>".to_string(),
        "from" => "from { match { … } return { … } }".to_string(),
        "optional" | "exists" | "match" => format!("{word} {{ … }}"),
        "where" => "match { …, <predicate> }".to_string(),
        "return" | "order" => format!("{word} {{ … }}"),
        "limit" => "limit <n>".to_string(),
        "distinct" => "return distinct { … }, or count(distinct <value>)".to_string(),
        "as" => "<value> as <name>".to_string(),
        "query" => "query <name>(…) { … }".to_string(),
        "insert" => "insert <Type> { … }".to_string(),
        "update" | "set" => "update $x set { … }".to_string(),
        "delete" => "delete $x".to_string(),
        "not" => "not <value>".to_string(),
        "is" | "null" => "<value> is null".to_string(),
        other => format!("<value> {other} <value>"),
    }
}

/// A list literal's element: a literal, or a negative number, which inside
/// a list is a literal rather than unary minus over one.
fn list_elem(pair: Pair<Rule>) -> R<Literal> {
    list_value(pair.into_inner().next().expect("grammar: a list element"))
}

/// A list element's literal: a `literal`, or a `neg_number`.
fn list_value(inner: Pair<Rule>) -> R<Literal> {
    if inner.as_rule() != Rule::neg_number {
        return literal(inner);
    }
    let number = inner
        .clone()
        .into_inner()
        .next()
        .expect("grammar: a negative number holds a number");
    match number.as_rule() {
        Rule::integer => {
            let magnitude = number.as_str().parse::<i128>().map_err(|e| {
                Refusal::from(diagnostic_at(Q005, format!("invalid integer: {e}"), &inner))
            })?;
            Ok(Literal::Integer(-magnitude))
        }
        Rule::float_lit => number
            .as_str()
            .parse::<f64>()
            .map(|value| Literal::Float(-value))
            .map_err(|e| Refusal::from(diagnostic_at(Q005, format!("invalid float: {e}"), &inner))),
        // `-1e3`: the literal rule prints the exponent's fix.
        _ => literal_of(number),
    }
}

fn literal(pair: Pair<Rule>) -> R<Literal> {
    literal_of(pair.into_inner().next().unwrap())
}

/// The literal one of `literal`'s alternatives writes.
fn literal_of(inner: Pair<Rule>) -> R<Literal> {
    let input = input_of(&inner);
    let parse_err = |e: CompilerError, at: &Pair<Rule>| {
        Refusal::from(compiler_error_to_diagnostic(e, position_of(at)))
    };
    Ok(match inner.as_rule() {
        Rule::string_lit => {
            Literal::String(parse_string_lit(&inner).map_err(|e| parse_err(e, &inner))?)
        }
        // An integer literal is read into the exact carrier, the whole
        // range of the integer types: a `U64` above the `I64` range is
        // written as a parameter's value is, and its context types it.
        Rule::integer => {
            let value = inner.as_str().parse::<i128>().map_err(|e| {
                Refusal::from(diagnostic_at(Q005, format!("invalid integer: {e}"), &inner))
            })?;
            Literal::Integer(value)
        }
        Rule::exp_float_rec => {
            let text = inner.as_str();
            let at = text.find(['e', 'E']).unwrap();
            let (s, _) = span_of(&inner);
            return Err(refusal(
                input,
                Q005,
                "an exponent needs a fraction: `2.0e3`, not `2e3`",
                span_of(&inner),
                vec![edit(s + at, s + at, ".0")],
                MACHINE,
            ));
        }
        Rule::float_lit => Literal::Float(inner.as_str().parse::<f64>().map_err(|e| {
            Refusal::from(diagnostic_at(Q005, format!("invalid float: {e}"), &inner))
        })?),
        Rule::bool_lit => Literal::Bool(inner.as_str() == "true"),
        Rule::date_lit | Rule::datetime_lit => {
            let is_date = inner.as_rule() == Rule::date_lit;
            let s = inner
                .clone()
                .into_inner()
                .find(|p| p.as_rule() == Rule::string_lit)
                .expect("grammar: a date literal holds a string");
            let text = parse_string_lit(&s).map_err(|e| parse_err(e, &s))?;
            if is_date {
                Literal::Date(text)
            } else {
                Literal::DateTime(text)
            }
        }
        Rule::list_lit => Literal::List(inner.into_inner().map(list_elem).collect::<R<Vec<_>>>()?),
        other => unreachable!("grammar: literal holds no {other:?}"),
    })
}
