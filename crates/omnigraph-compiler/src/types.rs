use arrow_schema::DataType;
use serde::{Deserialize, Serialize};

const MAX_VECTOR_DIM: u32 = i32::MAX as u32;

/// Refuse a `Date` string that carries a time of day. Arrow's `Utf8 -> Date32`
/// cast parses any unsigned string longer than 10 bytes as an instant and keeps
/// its UTC calendar day, so `2024-01-01T02:00:00+05:00` would store 2023-12-31.
pub fn check_date_literal(value: &str) -> Result<(), String> {
    let signed_extended_year = value.starts_with(['+', '-']);
    if signed_extended_year || value.len() <= 10 {
        return Ok(());
    }
    Err(format!(
        "invalid Date literal '{value}': a Date is a calendar day (YYYY-MM-DD); a string with a time of day belongs in a DateTime"
    ))
}

/// Refuse a `DateTime` string with a non-zero fractional digit past the third.
/// A `DateTime` is Arrow `Date64` milliseconds and its parsers floor the rest, so
/// `00:00:00.123456Z` would store and compare as `00:00:00.123Z`.
///
/// # Errors
///
/// The refusal message naming `value`. Only precision is judged: a string that
/// is not a `DateTime` at all can pass, and the parser refuses it.
pub fn check_datetime_literal(value: &str) -> Result<(), String> {
    let after_point = value.split_once('.').map_or("", |(_, rest)| rest);
    let millisecond_exact = after_point
        .bytes()
        .take_while(u8::is_ascii_digit)
        .skip(3)
        .all(|digit| digit == b'0');
    if millisecond_exact {
        return Ok(());
    }
    Err(format!(
        "invalid DateTime literal '{value}': a DateTime has millisecond precision; fractional-second digits past the third must be zero"
    ))
}

/// The day a `Date` literal names, as days since the Unix epoch: the one
/// parse the type checker and every writer and reader of a `Date` literal
/// share, [`check_date_literal`] in front of Arrow's `Utf8 -> Date32` cast.
///
/// # Errors
///
/// The refusal message naming `value`.
pub fn date_literal_days(value: &str) -> Result<i32, String> {
    check_date_literal(value)?;
    cast_date_literal_days(value)
}

/// The bare Arrow `Utf8 -> Date32` cast, a time-bearing string read as its
/// UTC day. [`date_literal_days`] fronts it with the check; a reader of ids
/// that old writers derived through this very cast calls it bare.
///
/// # Errors
///
/// The refusal message naming `value`.
pub fn cast_date_literal_days(value: &str) -> Result<i32, String> {
    use arrow_array::{Array, Date32Array, StringArray};
    let raw = StringArray::from(vec![Some(value)]);
    let casted = arrow_cast::cast::cast(&raw, &DataType::Date32)
        .map_err(|e| format!("invalid Date literal '{value}': {e}"))?;
    let out = casted
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or_else(|| "Date32 cast produced unexpected array".to_string())?;
    if out.is_null(0) {
        return Err(format!("invalid Date literal '{value}'"));
    }
    Ok(out.value(0))
}

/// The instant a `DateTime` literal names, as milliseconds since the Unix
/// epoch: the one parse the type checker and every writer and reader of a
/// `DateTime` literal share. A signed extended year is parsed as an ISO
/// local date-time in UTC; every other string goes through Arrow's
/// `Utf8 -> Date64` cast.
///
/// # Errors
///
/// The refusal message naming `value`.
pub fn datetime_literal_millis(value: &str) -> Result<i64, String> {
    use arrow_array::{Array, Date64Array, StringArray};
    if value.starts_with(['+', '-']) {
        return ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S"]
            .iter()
            .find_map(|format| chrono::NaiveDateTime::parse_from_str(value, format).ok())
            .map(|datetime| datetime.and_utc().timestamp_millis())
            .ok_or_else(|| format!("invalid DateTime literal '{value}'"));
    }
    let raw = StringArray::from(vec![Some(value)]);
    let casted = arrow_cast::cast::cast(&raw, &DataType::Date64)
        .map_err(|e| format!("invalid DateTime literal '{value}': {e}"))?;
    let out = casted
        .as_any()
        .downcast_ref::<Date64Array>()
        .ok_or_else(|| "Date64 cast produced unexpected array".to_string())?;
    if out.is_null(0) {
        return Err(format!("invalid DateTime literal '{value}'"));
    }
    Ok(out.value(0))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ScalarType {
    String,
    Bool,
    I32,
    I64,
    U32,
    U64,
    F32,
    F64,
    Date,
    DateTime,
    Vector(u32),
    Blob,
}

impl ScalarType {
    pub fn from_str_name(s: &str) -> Option<Self> {
        if let Some(inner) = s.strip_prefix("Vector(").and_then(|t| t.strip_suffix(')')) {
            let dim = inner.parse::<u32>().ok()?;
            if dim == 0 || dim > MAX_VECTOR_DIM {
                return None;
            }
            return Some(Self::Vector(dim));
        }

        match s {
            "String" => Some(Self::String),
            "Bool" => Some(Self::Bool),
            "I32" => Some(Self::I32),
            "I64" => Some(Self::I64),
            "U32" => Some(Self::U32),
            "U64" => Some(Self::U64),
            "F32" => Some(Self::F32),
            "F64" => Some(Self::F64),
            "Date" => Some(Self::Date),
            "DateTime" => Some(Self::DateTime),
            "Blob" => Some(Self::Blob),
            _ => None,
        }
    }

    pub fn to_arrow(&self) -> DataType {
        match self {
            Self::String => DataType::Utf8,
            Self::Bool => DataType::Boolean,
            Self::I32 => DataType::Int32,
            Self::I64 => DataType::Int64,
            Self::U32 => DataType::UInt32,
            Self::U64 => DataType::UInt64,
            Self::F32 => DataType::Float32,
            Self::F64 => DataType::Float64,
            Self::Date => DataType::Date32,
            Self::DateTime => DataType::Date64,
            Self::Blob => DataType::LargeBinary,
            Self::Vector(dim) => {
                let dim = i32::try_from(*dim)
                    .expect("vector dimension exceeds Arrow FixedSizeList i32 bound");
                DataType::FixedSizeList(
                    std::sync::Arc::new(arrow_schema::Field::new("item", DataType::Float32, true)),
                    dim,
                )
            }
        }
    }

    /// The inverse of [`Self::to_arrow`] over its image; `None` for an Arrow
    /// type no scalar maps to.
    pub fn from_arrow(data_type: &DataType) -> Option<Self> {
        Some(match data_type {
            DataType::Utf8 => Self::String,
            DataType::Boolean => Self::Bool,
            DataType::Int32 => Self::I32,
            DataType::Int64 => Self::I64,
            DataType::UInt32 => Self::U32,
            DataType::UInt64 => Self::U64,
            DataType::Float32 => Self::F32,
            DataType::Float64 => Self::F64,
            DataType::Date32 => Self::Date,
            DataType::Date64 => Self::DateTime,
            DataType::LargeBinary => Self::Blob,
            DataType::FixedSizeList(item, dim)
                if item.name() == "item"
                    && item.is_nullable()
                    && *item.data_type() == DataType::Float32 =>
            {
                Self::Vector(u32::try_from(*dim).ok()?)
            }
            _ => return None,
        })
    }

    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            Self::I32 | Self::I64 | Self::U32 | Self::U64 | Self::F32 | Self::F64
        )
    }

    /// The scalar argument types `min` and `max` accept.
    pub(crate) fn is_orderable(&self) -> bool {
        self.is_numeric()
            || matches!(
                self,
                Self::String | Self::Bool | Self::Date | Self::DateTime
            )
    }

    /// A type a `List` may hold: every scalar but `Vector` and `Blob`, as
    /// the schema's list types admit.
    pub(crate) fn is_list_element(&self) -> bool {
        self.is_orderable()
    }
}

impl std::fmt::Display for ScalarType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            Self::String => "String",
            Self::Bool => "Bool",
            Self::I32 => "I32",
            Self::I64 => "I64",
            Self::U32 => "U32",
            Self::U64 => "U64",
            Self::F32 => "F32",
            Self::F64 => "F64",
            Self::Date => "Date",
            Self::DateTime => "DateTime",
            Self::Blob => "Blob",
            Self::Vector(dim) => return write!(f, "Vector({})", dim),
        };
        write!(f, "{}", s)
    }
}

/// The one-column index declaration a node property carries, the strongest
/// of its annotations: a `@key` alone, an explicit `@index` (property-level
/// or body-level, with or without a `@key`), or `@index(fulltext, ...)`.
/// [`PropType::index_kinds`] reads it beside the type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexDeclaration {
    /// `@key` and no explicit `@index`.
    Key,
    /// An explicit `@index`.
    Index,
    /// `@index(fulltext, ...)`.
    FullText,
}

/// One index a one-column `@index` or `@key` declaration builds on a node
/// property (the query language RFC, section 4, "Scalar indexes"): a
/// BTREE for equality, ranges and order, a BITMAP for an enum or `Bool`, a
/// LABEL_LIST for a list's `in`, an NGRAM for a String's `contains`, the
/// full-text inverted index, or a vector index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PropIndexKind {
    Btree,
    Bitmap,
    LabelList,
    NGram,
    FullText,
    Vector,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PropType {
    pub scalar: ScalarType,
    pub nullable: bool,
    pub list: bool,
    pub enum_values: Option<Vec<String>>,
}

impl PropType {
    pub fn from_param_type_name(s: &str, nullable: bool) -> Option<Self> {
        if let Some(inner) = s
            .strip_prefix('[')
            .and_then(|value| value.strip_suffix(']'))
        {
            let scalar = ScalarType::from_str_name(inner)?;
            return Some(Self::list_of(scalar, nullable));
        }

        let scalar = ScalarType::from_str_name(s)?;
        Some(Self::scalar(scalar, nullable))
    }

    pub fn scalar(scalar: ScalarType, nullable: bool) -> Self {
        Self {
            scalar,
            nullable,
            list: false,
            enum_values: None,
        }
    }

    pub fn list_of(scalar: ScalarType, nullable: bool) -> Self {
        Self {
            scalar,
            nullable,
            list: true,
            enum_values: None,
        }
    }

    pub fn enum_type(mut values: Vec<String>, nullable: bool) -> Self {
        values.sort();
        values.dedup();
        Self {
            scalar: ScalarType::String,
            nullable,
            list: false,
            enum_values: Some(values),
        }
    }

    pub fn is_enum(&self) -> bool {
        self.enum_values.is_some()
    }

    /// The indexes a one-column `declaration` on a node property of this type
    /// builds, empty when the type is not indexable (a `Blob`, or a list of
    /// vectors or Blobs). Each is derived acceleration (invariant 7); the
    /// kinds follow the predicates Lance 13 answers per index
    /// (docs/dev/lance.md, the scalar index rows):
    ///
    /// - an enum or `Bool` takes a BITMAP, which answers equality, `!=`,
    ///   `in`, ranges and `is null` exactly, as a BTREE would, and no BTREE
    ///   beside it, since nothing orders through an index;
    /// - a list takes a LABEL_LIST, which answers `value in $x.list` exactly;
    /// - a free-text String takes a BTREE for equality, `in`, ranges and
    ///   `starts_with`; an explicit `@index` adds an NGRAM for `contains` (a
    ///   candidate superset Lance rechecks), which a `@key` alone does without,
    ///   since an identifier is matched by equality and its `contains` is
    ///   answered by the scan; and only `@index(fulltext, ...)` adds the
    ///   full-text index, since `match_terms` and `bm25` answer from the exact
    ///   scan whatever is built;
    /// - every other scalar takes a BTREE, and a vector its vector index,
    ///   whatever the declaration.
    ///
    /// The one rule index maintenance and the declared full-text columns
    /// share.
    pub fn index_kinds(&self, declaration: IndexDeclaration) -> &'static [PropIndexKind] {
        if self.list {
            return match self.scalar {
                ScalarType::Vector(_) | ScalarType::Blob => &[],
                _ => &[PropIndexKind::LabelList],
            };
        }
        match self.scalar {
            ScalarType::String if self.is_enum() => &[PropIndexKind::Bitmap],
            ScalarType::String => match declaration {
                IndexDeclaration::Key => &[PropIndexKind::Btree],
                IndexDeclaration::Index => &[PropIndexKind::NGram, PropIndexKind::Btree],
                IndexDeclaration::FullText => &[
                    PropIndexKind::FullText,
                    PropIndexKind::NGram,
                    PropIndexKind::Btree,
                ],
            },
            ScalarType::Bool => &[PropIndexKind::Bitmap],
            ScalarType::Vector(_) => &[PropIndexKind::Vector],
            ScalarType::DateTime
            | ScalarType::Date
            | ScalarType::I32
            | ScalarType::I64
            | ScalarType::U32
            | ScalarType::U64
            | ScalarType::F32
            | ScalarType::F64 => &[PropIndexKind::Btree],
            ScalarType::Blob => &[],
        }
    }

    /// Whether this is a free-text String: a String that is neither an enum
    /// nor a list, the only type lexical search reads and a full-text index
    /// covers.
    pub fn is_free_text_string(&self) -> bool {
        matches!(self.scalar, ScalarType::String) && !self.list && !self.is_enum()
    }

    pub fn to_arrow(&self) -> DataType {
        let scalar_dt = self.scalar.to_arrow();
        if self.list {
            DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                "item", scalar_dt, true,
            )))
        } else {
            scalar_dt
        }
    }

    /// The inverse of [`Self::to_arrow`] over its image, non-nullable and
    /// enum-free (both are erased by `to_arrow`); `None` outside the image.
    pub fn from_arrow(data_type: &DataType) -> Option<Self> {
        if let DataType::List(item) = data_type {
            if item.name() != "item" || !item.is_nullable() {
                return None;
            }
            return Some(Self::list_of(
                ScalarType::from_arrow(item.data_type())?,
                false,
            ));
        }
        Some(Self::scalar(ScalarType::from_arrow(data_type)?, false))
    }

    pub fn display_name(&self) -> String {
        let base = if let Some(values) = &self.enum_values {
            format!("enum({})", values.join(", "))
        } else {
            self.scalar.to_string()
        };
        let wrapped = if self.list {
            format!("[{}]", base)
        } else {
            base
        };
        if self.nullable {
            format!("{}?", wrapped)
        } else {
            wrapped
        }
    }
}

/// An expression's value type and nullability, independent of enum membership.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExprType {
    Value {
        scalar: ScalarType,
        list: bool,
        nullable: bool,
    },
    /// A node reference; `nullable` where an `optional` introduced it, so
    /// a row it kept without a match holds no node.
    Node {
        type_name: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        nullable: bool,
    },
    /// An edge reference column of the core IR; `type_name` may hold the
    /// alternatives of an edge selector, joined by `|`; `nullable` as a
    /// node's.
    Edge {
        type_name: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        nullable: bool,
    },
    /// Internal exact comparison carrier, never a declared parameter or result.
    ExactInteger { list: bool, nullable: bool },
}

impl ExprType {
    /// An edge reference whose selector holds several edge types: its
    /// identity is its type and its id, not its id alone.
    pub fn selects_several_edge_types(&self) -> bool {
        matches!(self, Self::Edge { type_name, .. } if type_name.contains('|'))
    }

    pub fn from_prop(prop: &PropType) -> Self {
        Self::Value {
            scalar: prop.scalar,
            list: prop.list,
            nullable: prop.nullable,
        }
    }

    pub fn nullable(&self) -> bool {
        match self {
            Self::Value { nullable, .. }
            | Self::ExactInteger { nullable, .. }
            | Self::Node { nullable, .. }
            | Self::Edge { nullable, .. } => *nullable,
        }
    }

    /// A node reference of `type_name` that is never null.
    pub fn node(type_name: impl Into<String>) -> Self {
        Self::Node {
            type_name: type_name.into(),
            nullable: false,
        }
    }

    /// An edge reference of `type_name` that is never null.
    pub fn edge(type_name: impl Into<String>) -> Self {
        Self::Edge {
            type_name: type_name.into(),
            nullable: false,
        }
    }

    pub fn is_list(&self) -> bool {
        match self {
            Self::Value { list, .. } | Self::ExactInteger { list, .. } => *list,
            Self::Node { .. } | Self::Edge { .. } => false,
        }
    }

    /// Domain equality retains list shape and ignores only outer nullability.
    pub fn same_domain(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Value {
                    scalar: left,
                    list: ll,
                    ..
                },
                Self::Value {
                    scalar: right,
                    list: rl,
                    ..
                },
            ) => left == right && ll == rl,
            (Self::ExactInteger { list: left, .. }, Self::ExactInteger { list: right, .. }) => {
                left == right
            }
            (
                Self::Node {
                    type_name: left, ..
                },
                Self::Node {
                    type_name: right, ..
                },
            )
            | (
                Self::Edge {
                    type_name: left, ..
                },
                Self::Edge {
                    type_name: right, ..
                },
            ) => left == right,
            _ => false,
        }
    }

    /// The scalar comparison carrier shared by exact values and aggregate state.
    pub const fn exact_integer_arrow() -> DataType {
        DataType::Decimal128(38, 0)
    }

    pub fn spelling(&self) -> String {
        match self {
            Self::Value {
                scalar,
                list,
                nullable,
            } => PropType {
                scalar: *scalar,
                nullable: *nullable,
                list: *list,
                enum_values: None,
            }
            .display_name(),
            Self::Node {
                type_name,
                nullable,
            } => format!("{type_name}{}", if *nullable { "?" } else { "" }),
            Self::Edge {
                type_name,
                nullable,
            } => format!("edge {type_name}{}", if *nullable { "?" } else { "" }),
            Self::ExactInteger { list, nullable } => format!(
                "{}{}",
                if *list {
                    "[exact_integer]"
                } else {
                    "exact_integer"
                },
                if *nullable { "?" } else { "" }
            ),
        }
    }

    /// Arrow type for values; node object fields are supplied by the catalog.
    pub fn to_arrow(&self) -> Option<DataType> {
        match self {
            Self::Value {
                scalar,
                list,
                nullable,
            } => Some(
                PropType {
                    scalar: *scalar,
                    nullable: *nullable,
                    list: *list,
                    enum_values: None,
                }
                .to_arrow(),
            ),
            Self::Node { .. } | Self::Edge { .. } => None,
            Self::ExactInteger { list, .. } => Some(if *list {
                DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                    "item",
                    Self::exact_integer_arrow(),
                    true,
                )))
            } else {
                Self::exact_integer_arrow()
            }),
        }
    }
}

/// One aggregate call's logical signature, decided by typecheck.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AggSignature {
    pub arg: ExprType,
    pub result: ExprType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Out,
    In,
    /// Undirected: traverse the edge both ways, deduplicated per source
    /// (`$a <edge> $b`). Only valid on same-endpoint-type edges.
    Both,
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use std::sync::Arc;

    #[test]
    fn vector_to_arrow_uses_nullable_float32_child() {
        let dt = ScalarType::Vector(4).to_arrow();
        assert_eq!(
            dt,
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4)
        );
    }

    #[test]
    fn scalar_type_from_str_name_rejects_vector_dimensions_outside_arrow_bounds() {
        let too_large = format!("Vector({})", (i32::MAX as u64) + 1);
        assert!(ScalarType::from_str_name(&too_large).is_none());
        assert_eq!(
            ScalarType::from_str_name("Vector(2147483647)"),
            Some(ScalarType::Vector(2147483647))
        );
    }

    const EVERY_SCALAR: [ScalarType; 12] = [
        ScalarType::String,
        ScalarType::Bool,
        ScalarType::I32,
        ScalarType::I64,
        ScalarType::U32,
        ScalarType::U64,
        ScalarType::F32,
        ScalarType::F64,
        ScalarType::Date,
        ScalarType::DateTime,
        ScalarType::Vector(3),
        ScalarType::Blob,
    ];

    #[test]
    fn from_arrow_inverts_to_arrow_over_every_scalar_list_and_nullability() {
        for scalar in EVERY_SCALAR {
            assert_eq!(ScalarType::from_arrow(&scalar.to_arrow()), Some(scalar));
            for list in [false, true] {
                for nullable in [false, true] {
                    let prop = if list {
                        PropType::list_of(scalar, nullable)
                    } else {
                        PropType::scalar(scalar, nullable)
                    };
                    let mut expected = prop.clone();
                    expected.nullable = false;
                    assert_eq!(
                        PropType::from_arrow(&prop.to_arrow()),
                        Some(expected),
                        "{prop:?}"
                    );
                }
            }
        }
        assert_eq!(
            PropType::from_arrow(&PropType::enum_type(vec!["a".into()], true).to_arrow()),
            Some(PropType::scalar(ScalarType::String, false))
        );
        assert_eq!(
            ScalarType::from_arrow(&DataType::Struct(Default::default())),
            None
        );
        assert_eq!(ScalarType::from_arrow(&DataType::Int8), None);
    }

    #[test]
    fn to_arrow_image_table_is_pinned() {
        let table: [(ScalarType, DataType); 11] = [
            (ScalarType::String, DataType::Utf8),
            (ScalarType::Bool, DataType::Boolean),
            (ScalarType::I32, DataType::Int32),
            (ScalarType::I64, DataType::Int64),
            (ScalarType::U32, DataType::UInt32),
            (ScalarType::U64, DataType::UInt64),
            (ScalarType::F32, DataType::Float32),
            (ScalarType::F64, DataType::Float64),
            (ScalarType::Date, DataType::Date32),
            (ScalarType::DateTime, DataType::Date64),
            (ScalarType::Blob, DataType::LargeBinary),
        ];
        for (scalar, data_type) in table {
            assert_eq!(scalar.to_arrow(), data_type, "{scalar:?}");
        }
        assert_eq!(
            PropType::list_of(ScalarType::I32, true).to_arrow(),
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))
        );
    }

    #[test]
    fn prop_type_from_param_type_name_supports_lists_and_nullable_scalars() {
        assert_eq!(
            PropType::from_param_type_name("[DateTime]", false),
            Some(PropType::list_of(ScalarType::DateTime, false))
        );
        assert_eq!(
            PropType::from_param_type_name("DateTime", true),
            Some(PropType::scalar(ScalarType::DateTime, true))
        );
    }
}
