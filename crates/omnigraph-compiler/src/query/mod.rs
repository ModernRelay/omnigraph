pub mod bind;
mod canonical;
pub mod check;
pub mod codes;
pub mod depth;
pub mod descriptor;
pub mod diagnostic;
pub mod file;
// Only the migration and diagnostic tests replay compiler suggestions.
#[cfg(any(test, feature = "test-util"))]
pub mod fix;
pub mod lint;
pub mod parser;
pub mod syntax;
pub mod value;
