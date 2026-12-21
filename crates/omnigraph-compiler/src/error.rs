use thiserror::Error;

pub use crate::query::diagnostic::{QueryCode, QueryDiagnostic};

#[derive(Debug, Error)]
pub enum SchemaIdentityError {
    #[error("invalid schema identity domain: {0}")]
    InvalidDomain(String),

    #[error("schema identity id for {entity} must be nonzero (got {value})")]
    ZeroId { entity: String, value: u64 },

    #[error("schema identity allocator is exhausted")]
    AllocatorExhausted,

    #[error("invalid accepted SchemaIR: {0}")]
    InvalidIr(String),

    #[error("schema identity resolution failed: {0}")]
    Resolution(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSpan {
    pub start: usize,
    pub end: usize,
}

impl SourceSpan {
    pub fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseDiagnostic {
    pub message: String,
    pub span: Option<SourceSpan>,
}

impl ParseDiagnostic {
    pub fn new(message: String, span: Option<SourceSpan>) -> Self {
        Self { message, span }
    }
}

impl std::fmt::Display for ParseDiagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ParseDiagnostic {}

pub fn render_span(span: SourceSpan) -> SourceSpan {
    SourceSpan {
        start: span.start,
        end: span.end.max(span.start.saturating_add(1)),
    }
}

pub fn decode_string_literal(raw: &str) -> Result<String> {
    // A string takes single or double quotes, with the same escapes.
    let inner = raw
        .strip_prefix('"')
        .and_then(|inner| inner.strip_suffix('"'))
        .or_else(|| {
            raw.strip_prefix('\'')
                .and_then(|inner| inner.strip_suffix('\''))
        })
        .unwrap_or(raw);

    let mut decoded = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            decoded.push(ch);
            continue;
        }

        let escaped = chars
            .next()
            .ok_or_else(|| CompilerError::Parse("unterminated escape sequence".to_string()))?;
        match escaped {
            '"' => decoded.push('"'),
            '\'' => decoded.push('\''),
            '\\' => decoded.push('\\'),
            'n' => decoded.push('\n'),
            'r' => decoded.push('\r'),
            't' => decoded.push('\t'),
            other => {
                return Err(CompilerError::Parse(format!(
                    "unsupported escape sequence: \\{}",
                    other
                )));
            }
        }
    }

    Ok(decoded)
}

#[derive(Debug, Error)]
pub enum CompilerError {
    /// A schema (`.pg`) parse refusal, or a string helper's; query parse
    /// refusals are `Query` diagnostics.
    #[error("parse error: {0}")]
    Parse(String),

    #[error("catalog error: {0}")]
    Catalog(String),

    /// Every query compile diagnostic, parse (`Q…`) or typecheck (`T…`),
    /// with its code, position or stage, message and fix; `Display` is the
    /// diagnostic's legacy one-line form.
    #[error("{0}")]
    Query(Box<QueryDiagnostic>),

    #[error("storage error: {0}")]
    Storage(String),

    #[error(
        "@unique constraint violation on {type_name}.{property}: duplicate value '{value}' in input entities at positions {first_input_position} and {second_input_position}"
    )]
    UniqueConstraint {
        type_name: String,
        property: String,
        value: String,
        first_input_position: usize,
        second_input_position: usize,
    },

    #[error("plan error: {0}")]
    Plan(String),

    #[error("execution error: {0}")]
    Execution(String),

    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("lance error: {0}")]
    Lance(String),

    #[error("manifest error: {0}")]
    Manifest(String),

    #[error(transparent)]
    SchemaIdentity(#[from] SchemaIdentityError),
}

impl CompilerError {
    /// A typecheck diagnostic under `code`; `message` states what was
    /// expected or violated without the code prefix, which `Display` adds.
    pub fn typed(code: QueryCode, message: impl Into<String>) -> Self {
        Self::Query(Box::new(QueryDiagnostic::typecheck(code, message)))
    }

    /// A query compile error carrying `diagnostic`.
    pub fn query(diagnostic: QueryDiagnostic) -> Self {
        Self::Query(Box::new(diagnostic))
    }

    /// The structured diagnostic behind a query compile error, when this is
    /// one.
    pub fn diagnostic(&self) -> Option<&QueryDiagnostic> {
        match self {
            Self::Query(diagnostic) => Some(diagnostic),
            _ => None,
        }
    }
}

pub type Result<T> = std::result::Result<T, CompilerError>;

#[cfg(test)]
mod tests {
    use super::{CompilerError, SourceSpan, decode_string_literal, render_span};

    #[test]
    fn source_span_preserves_zero_width() {
        let span = SourceSpan::new(7, 7);
        assert_eq!(span.start, 7);
        assert_eq!(span.end, 7);
    }

    #[test]
    fn render_span_widens_zero_width_for_diagnostics() {
        let rendered = render_span(SourceSpan::new(7, 7));
        assert_eq!(rendered.start, 7);
        assert_eq!(rendered.end, 8);
    }

    #[test]
    fn decode_string_literal_supports_common_escapes() {
        let decoded = decode_string_literal("\"a\\n\\r\\t\\\\\\\"b\"").unwrap();
        assert_eq!(decoded, "a\n\r\t\\\"b");
    }

    #[test]
    fn compiler_error_parse_display_is_stable() {
        let err = CompilerError::Parse("bad token".to_string());
        assert_eq!(err.to_string(), "parse error: bad token");
    }

    #[test]
    fn unique_constraint_display_names_input_entities() {
        let err = CompilerError::UniqueConstraint {
            type_name: "Person".to_string(),
            property: "email".to_string(),
            value: "same@example.com".to_string(),
            first_input_position: 3,
            second_input_position: 7,
        };
        assert_eq!(
            err.to_string(),
            "@unique constraint violation on Person.email: duplicate value \
             'same@example.com' in input entities at positions 3 and 7"
        );
    }
}
