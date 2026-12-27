//! Checks of the `@param_node` and `@row_node` annotations.
//!
//! A binding says that a parameter or a result column carries the key of a
//! node type. It is metadata for clients; execution, policy and identity
//! never read it. The check is the only place a binding earns trust, so it
//! asks the compiler's own resolution rather than names: the parameter is a
//! declared `String`, the type is a node type with one `String` key, and a
//! column is the key property of a node variable of that type.

use crate::catalog::Catalog;
use crate::error::{CompilerError, Result};
use crate::types::{PropType, ScalarType};

use super::ast::{EntityBinding, QueryDecl};
use super::codes::T63;
use super::typecheck::{BoundVariable, CheckedReadQuery, ResolvedType, TypedExpr};

fn refuse<T>(message: String) -> Result<T> {
    Err(CompilerError::typed(T63, message))
}

/// `Ok` when the node type exists and has one `String` key; the key's name.
fn key_property<'a>(
    catalog: &'a Catalog,
    annotation: &str,
    binding: &EntityBinding,
) -> Result<&'a str> {
    let Some(node) = catalog.node_types.get(&binding.node_type) else {
        return refuse(format!(
            "{annotation}(\"{}\", \"{}\"): `{}` is not a node type of the schema",
            binding.name, binding.node_type, binding.node_type
        ));
    };
    let key = match node.key.as_deref() {
        Some([key]) => key.as_str(),
        _ => {
            return refuse(format!(
                "{annotation}(\"{}\", \"{}\"): `{}` needs exactly one `@key` property",
                binding.name, binding.node_type, binding.node_type
            ));
        }
    };
    let is_string = node
        .properties
        .get(key)
        .is_some_and(|ty| ty.scalar == ScalarType::String && !ty.list);
    if !is_string {
        return refuse(format!(
            "{annotation}(\"{}\", \"{}\"): the key `{}.{key}` must be a `String`",
            binding.name, binding.node_type, binding.node_type
        ));
    }
    Ok(key)
}

/// Check the parameter bindings of a read or a mutation.
pub(super) fn check_param_nodes(catalog: &Catalog, query: &QueryDecl) -> Result<()> {
    for binding in &query.param_nodes {
        key_property(catalog, "@param_node", binding)?;
        let Some(param) = query.params.iter().find(|param| param.name == binding.name) else {
            return refuse(format!(
                "@param_node(\"{}\", \"{}\"): the query declares no parameter `{}`; \
                 name it without the `$`",
                binding.name, binding.node_type, binding.name
            ));
        };
        let carries_string = PropType::from_param_type_name(&param.type_name, param.nullable)
            .is_some_and(|ty| ty.scalar == ScalarType::String && !ty.list);
        if !carries_string {
            return refuse(format!(
                "@param_node(\"{}\", \"{}\"): parameter `${}` is `{}`; a bound parameter \
                 is a `String`",
                binding.name, binding.node_type, param.name, param.type_name
            ));
        }
    }
    Ok(())
}

/// A mutation returns no rows, so it has no column to bind.
pub(super) fn refuse_row_nodes_on_mutation(query: &QueryDecl) -> Result<()> {
    match query.row_nodes.first() {
        Some(binding) => refuse(format!(
            "@row_node(\"{}\", \"{}\"): a mutation returns no rows; bind its parameters \
             with @param_node",
            binding.name, binding.node_type
        )),
        None => Ok(()),
    }
}

/// Check the column bindings of a read against its checked return items.
pub(super) fn check_row_nodes(
    catalog: &Catalog,
    query: &QueryDecl,
    checked: &CheckedReadQuery,
) -> Result<()> {
    for binding in &query.row_nodes {
        let key = key_property(catalog, "@row_node", binding)?;
        let Some(item) = checked
            .returns
            .iter()
            .find(|item| item.executed_column == binding.name)
        else {
            return refuse(format!(
                "@row_node(\"{}\", \"{}\"): the query returns no column `{}`; name the \
                 column as the result carries it, an alias when the projection has one",
                binding.name, binding.node_type, binding.name
            ));
        };
        let TypedExpr::PropAccess {
            variable,
            property,
            ty: ResolvedType::Scalar(_),
        } = &item.expr
        else {
            return refuse(format!(
                "@row_node(\"{}\", \"{}\"): column `{}` is not a plain property of a \
                 node; bind the `{}.{key}` column",
                binding.name, binding.node_type, binding.name, binding.node_type
            ));
        };
        let bound_type = match checked.bindings().get(variable) {
            Some(BoundVariable::Node { type_name }) => Some(type_name.as_str()),
            _ => None,
        };
        if bound_type != Some(binding.node_type.as_str()) || property != key {
            return refuse(format!(
                "@row_node(\"{}\", \"{}\"): column `{}` is `${variable}.{property}`, not the \
                 key `{}.{key}`",
                binding.name, binding.node_type, binding.name, binding.node_type
            ));
        }
    }
    Ok(())
}
