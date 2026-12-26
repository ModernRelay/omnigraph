pub mod analysis;
pub mod ast;
pub mod one_way;
pub mod parser;
pub mod vector;

/// Every property name starting with `_` is reserved for system columns
/// (ADR 0040). Enforce this at schema admission and IR validation.
pub fn is_reserved_system_column_name(name: &str) -> bool {
    name.starts_with('_')
}

/// The write path enforces uniqueness on scalar values only.
pub(crate) fn unsupported_unique_type(ty: &crate::types::PropType) -> Option<&'static str> {
    use crate::types::ScalarType;

    if ty.list {
        Some("list")
    } else if matches!(ty.scalar, ScalarType::Vector(_)) {
        Some("vector")
    } else if matches!(ty.scalar, ScalarType::Blob) {
        Some("blob")
    } else {
        None
    }
}

/// Give a specific diagnostic when a property would shadow a ranking column.
pub(crate) fn is_reserved_search_output_column(name: &str) -> bool {
    name == crate::query::value::DISTANCE_COLUMN
        || name == crate::query::value::SCORE_COLUMN
        || name == crate::query::value::RRF_COLUMN
}
