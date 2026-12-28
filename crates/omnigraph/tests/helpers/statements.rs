//! Mutations built as declarations, for statements no GQ text spells: the
//! row count of a statement, and `Link`, `Unlink` and `Relink`.

use omnigraph::MutationReceipt;
use omnigraph::error::{ManifestConflictDetails, ManifestError, OmniError};
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::ast::{
    EdgeEnd, ExpectRows, Expr, LinkMutation, Literal, Mutation, MutationAssignment, NodeRef,
    QueryDecl, RelinkMutation, RowCount, Statement, UnlinkMutation,
};

use super::Session;

pub fn text(value: &str) -> Expr {
    Expr::Literal(Literal::String(value.to_string()))
}

pub fn set(property: &str, value: Expr) -> MutationAssignment {
    MutationAssignment {
        property: property.to_string(),
        value,
    }
}

pub fn number(value: i128) -> Expr {
    Expr::Literal(Literal::Integer(value))
}

pub fn slug(value: &str) -> NodeRef {
    NodeRef::Key(vec![set("slug", text(value))])
}

pub fn mutation(statements: Vec<Statement<Mutation>>) -> QueryDecl {
    // The one mutation text there is supplies every field but the statements.
    let file = omnigraph_compiler::query::parser::parse_query(
        "query m() { delete Person where slug = \"\" }",
    )
    .unwrap();
    QueryDecl {
        mutations: statements,
        ..file.single_decl().clone()
    }
}

/// The statements of a GQ mutation body.
pub fn gq(body: &str) -> Vec<Statement<Mutation>> {
    omnigraph_compiler::query::parser::parse_query(&format!("query m() {{ {body} }}"))
        .unwrap()
        .single_decl()
        .mutations
        .clone()
}

pub fn expecting(mut statement: Statement<Mutation>, count: RowCount) -> Statement<Mutation> {
    statement.expect = ExpectRows::new(count);
    statement
}

pub async fn run(
    db: &Session,
    statements: Vec<Statement<Mutation>>,
) -> Result<MutationReceipt, OmniError> {
    run_on(db, "main", statements).await
}

pub async fn run_on(
    db: &Session,
    branch: &str,
    statements: Vec<Statement<Mutation>>,
) -> Result<MutationReceipt, OmniError> {
    db.mutate_declaration_as_with_receipt(
        Some(branch),
        &mutation(statements),
        &ParamMap::new(),
        None,
        None,
    )
    .await
}

pub fn link(
    edge: &str,
    from: &str,
    to: &str,
    on_create: Vec<MutationAssignment>,
) -> Statement<Mutation> {
    Mutation::Link(LinkMutation {
        type_name: edge.to_string(),
        from: slug(from),
        to: slug(to),
        key: Vec::new(),
        on_create,
    })
    .into()
}

pub fn unlink(edge: &str, from: &str, to: &str) -> Statement<Mutation> {
    Mutation::Unlink(UnlinkMutation {
        type_name: edge.to_string(),
        from: slug(from),
        to: slug(to),
        key: Vec::new(),
    })
    .into()
}

/// Move the `to` end of the edge that leaves `from`.
pub fn relink(edge: &str, from: &str, was: Option<&str>, now: &str) -> Statement<Mutation> {
    Mutation::Relink(RelinkMutation {
        type_name: edge.to_string(),
        end: EdgeEnd::To,
        anchor: slug(from),
        was: was.map(slug),
        now: slug(now),
        key: Vec::new(),
    })
    .into()
}

pub fn details(error: &OmniError) -> &ManifestConflictDetails {
    match error {
        OmniError::Manifest(ManifestError {
            details: Some(details),
            ..
        }) => details,
        other => panic!("expected typed conflict details, got {other:?}"),
    }
}
