//! A read whose answer is a tree of lists, and its split into flat reads.
//!
//! A [`TreeRead`] is a root read with lists hanging on its bindings, each list
//! a read of its own with lists of its own. [`shred`] turns it into one
//! ordinary [`QueryDecl`] per level ("Query shredding", Cheney, Lindley and
//! Wadler, SIGMOD 2014): a list's read keeps to the parents it is given,
//! returns which of them each row belongs to, and counts its limit within one
//! parent. Each flat read is checked, lowered and planned as any read is, so no
//! operator knows of nesting, sibling lists never meet in a join, and the
//! number of reads is the number of levels, whatever the number of rows.

use std::collections::HashSet;

use crate::catalog::schema_ir::SYSTEM_COLUMNS_META;
use crate::error::{CompilerError, Result};

use super::ast::{
    Binding, Clause, Expr, MutationWriteMode, Ordering, Param, Projection, QueryDecl,
};
use super::typecheck::expr_contains_aggregate;

/// The most lists one tree may hold.
pub const MAX_TREE_LISTS: usize = 64;

/// The parameter a list's read takes its parents' ids from, and the column it
/// returns each row's parent in. No name GQ text declares holds an `@`, and a
/// name that began with `~` would be a column the engine hides.
pub const PARENTS_PARAM: &str = "parents@id";
const PARENT_COLUMN: &str = "parent@id";

/// The column of a list's rows that holds the place, in the rows of the level
/// it hangs on, of the row this one belongs to.
pub const PARENT_OCCURRENCE: &str = "parent_occurrence_id";
/// The column of a list's rows that holds a row's place within its list.
pub const CHILD_ORDINAL: &str = "child_ordinal";

/// A read of a tree of lists under one name and one set of parameters.
#[derive(Debug, Clone)]
pub struct TreeRead {
    pub name: String,
    pub params: Vec<Param>,
    pub root: TreeLevel,
}

/// One level of a tree: what a read matches, returns, orders and cuts, and the
/// lists that hang on its rows. The fields mean what [`QueryDecl`]'s do.
#[derive(Debug, Clone, Default)]
pub struct TreeLevel {
    pub match_clause: Vec<Clause>,
    pub return_clause: Vec<Projection>,
    pub distinct: bool,
    pub order_clause: Vec<Ordering>,
    pub limit: Option<u64>,
    pub lists: Vec<TreeList>,
}

/// A list on every row of the level that holds it.
///
/// `level` matches with `parent`, a node binding the enclosing level's match
/// clause declares, already bound to the row's node. Its order and limit apply
/// within one row, and rows its order leaves equal follow their bindings' ids.
/// A level that returns aggregates alone gives every row of the enclosing level
/// one row, over no match included; with group keys beside them it gives one
/// per group.
#[derive(Debug, Clone)]
pub struct TreeList {
    pub name: String,
    pub parent: String,
    pub level: TreeLevel,
}

/// The flat reads of a tree, each after the one whose rows it hangs on.
#[derive(Debug, Clone)]
pub struct ShreddedRead {
    pub levels: Vec<FlatLevel>,
}

/// One flat read. Its columns are the parent's id where it has a parent, then
/// the columns the level returns, then the ids of the bindings that hold lists.
#[derive(Debug, Clone)]
pub struct FlatLevel {
    /// The list's name; the tree's at the root.
    pub name: String,
    pub parent: Option<ParentKey>,
    /// Each parent has exactly one row: every return item is an aggregate.
    pub reduces: bool,
    /// How many columns the level returns itself.
    pub returned: usize,
    pub decl: QueryDecl,
}

/// The column of an earlier level that holds the ids a level hangs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParentKey {
    pub level: usize,
    pub column: usize,
}

/// The binding of an earlier level that a list hangs on.
#[derive(Clone, Copy)]
struct Holder<'t> {
    level: usize,
    variable: &'t str,
}

/// Split `tree` into its flat reads. What they match and return is checked
/// where every read is, by the type checker.
///
/// # Errors
///
/// A tree of more than [`MAX_TREE_LISTS`] lists; two lists of one name on one
/// level; a list that returns one of the two columns every list has; a list on a
/// binding its enclosing level does not declare, or under a
/// level whose rows are groups; aggregates mixed into expressions where a list
/// returns nothing else.
pub fn shred(tree: &TreeRead) -> Result<ShreddedRead> {
    let mut levels: Vec<FlatLevel> = Vec::new();
    let mut pending = vec![(tree.name.as_str(), None, &tree.root)];
    // Breadth first, so a level's place is known before its lists are reached.
    let mut next = 0;
    while next < pending.len() {
        let (name, on, level) = pending[next];
        next += 1;
        let place = levels.len();
        let mut names = HashSet::new();
        for list in &level.lists {
            if !names.insert(&list.name) {
                return Err(refused(format!(
                    "`{name}` holds two lists named `{}`",
                    list.name
                )));
            }
            let hangs = Holder {
                level: place,
                variable: &list.parent,
            };
            pending.push((&list.name, Some(hangs), &list.level));
        }
        if pending.len() > MAX_TREE_LISTS + 1 {
            return Err(refused(format!(
                "a tree may hold {MAX_TREE_LISTS} lists; `{}` holds more",
                tree.name
            )));
        }
        let flat = flatten(tree, name, on, level, &levels)?;
        levels.push(flat);
    }
    Ok(ShreddedRead { levels })
}

fn refused(message: String) -> CompilerError {
    CompilerError::Plan(message)
}

fn id_of(variable: &str) -> Expr {
    Expr::PropAccess {
        variable: variable.to_string(),
        property: SYSTEM_COLUMNS_META.id.to_string(),
    }
}

/// The type a level's match clause declares `variable` with.
fn declared_type<'d>(decl: &'d QueryDecl, variable: &str) -> Option<&'d str> {
    decl.match_clause.iter().find_map(|clause| match clause {
        Clause::Binding(binding) if binding.variable == variable => {
            Some(binding.type_name.as_str())
        }
        _ => None,
    })
}

fn flatten(
    tree: &TreeRead,
    name: &str,
    on: Option<Holder<'_>>,
    level: &TreeLevel,
    above: &[FlatLevel],
) -> Result<FlatLevel> {
    let aggregates = level
        .return_clause
        .iter()
        .filter(|item| expr_contains_aggregate(&item.expr))
        .count();
    if !level.lists.is_empty() && (aggregates > 0 || level.distinct) {
        return Err(refused(format!(
            "the rows of `{name}` are groups, which no list can hang on; read its lists beside it"
        )));
    }
    let reduces = aggregates > 0 && aggregates == level.return_clause.len();
    if on.is_some()
        && let Some(taken) = level.return_clause.iter().find_map(|item| {
            item.alias
                .as_deref()
                .filter(|alias| [PARENT_OCCURRENCE, CHILD_ORDINAL].contains(alias))
        })
    {
        return Err(refused(format!(
            "`{name}` returns `{taken}`, a column every list already has; name it otherwise"
        )));
    }
    if on.is_some()
        && reduces
        && !level
            .return_clause
            .iter()
            .all(|item| matches!(item.expr, Expr::Aggregate { .. }))
    {
        return Err(refused(format!(
            "`{name}` returns one row per parent, over no match too, so each item is an \
             aggregate alone; compare it where the row is read"
        )));
    }

    let mut decl = QueryDecl {
        name: tree.name.clone(),
        description: None,
        instruction: None,
        params: tree.params.clone(),
        match_clause: level.match_clause.clone(),
        return_clause: level.return_clause.clone(),
        distinct: level.distinct,
        order_clause: level.order_clause.clone(),
        limit: level.limit,
        limit_per: 0,
        mutations: Vec::new(),
        write_mode: MutationWriteMode::Publish,
    };
    let parent = on
        .map(|Holder { level, variable }| {
            let holder = &above[level];
            let type_name = declared_type(&holder.decl, variable).ok_or_else(|| {
                refused(format!(
                    "`{name}` hangs on `${variable}`, which `{}` does not declare as a node",
                    holder.name
                ))
            })?;
            decl.params.push(Param {
                name: PARENTS_PARAM.to_string(),
                type_name: "[String]".to_string(),
                nullable: false,
            });
            decl.match_clause.splice(
                0..0,
                [
                    Clause::Binding(Binding {
                        variable: variable.to_string(),
                        type_name: type_name.to_string(),
                        prop_matches: Vec::new(),
                    }),
                    Clause::Filter(Expr::In {
                        needle: Box::new(id_of(variable)),
                        list: Box::new(Expr::Variable(PARENTS_PARAM.to_string())),
                    }),
                ],
            );
            decl.return_clause.insert(
                0,
                Projection {
                    expr: id_of(variable),
                    alias: Some(PARENT_COLUMN.to_string()),
                },
            );
            decl.order_clause.insert(
                0,
                Ordering {
                    expr: id_of(variable),
                    descending: false,
                    explicit: false,
                },
            );
            decl.limit_per = usize::from(decl.limit.is_some());
            Ok::<_, CompilerError>(ParentKey {
                level,
                column: key_column(holder, variable)?,
            })
        })
        .transpose()?;
    for variable in held(level) {
        decl.return_clause.push(Projection {
            expr: id_of(variable),
            alias: Some(key_name(variable)),
        });
    }
    Ok(FlatLevel {
        name: name.to_string(),
        parent,
        // A limit of 0 keeps not even the row an aggregate has over no match.
        reduces: on.is_some() && reduces && level.limit != Some(0),
        returned: level.return_clause.len(),
        decl,
    })
}

fn key_name(variable: &str) -> String {
    format!("key@{variable}")
}

/// The bindings of `level` that hold a list, each once, in the lists' order.
fn held(level: &TreeLevel) -> Vec<&str> {
    let mut held: Vec<&str> = Vec::new();
    for list in &level.lists {
        if !held.contains(&list.parent.as_str()) {
            held.push(&list.parent);
        }
    }
    held
}

/// Where `level` returns the ids of `variable`, one of its [`held`] bindings.
fn key_column(level: &FlatLevel, variable: &str) -> Result<usize> {
    let name = key_name(variable);
    level
        .decl
        .return_clause
        .iter()
        .position(|item| item.alias.as_deref() == Some(name.as_str()))
        .ok_or_else(|| refused(format!("`{}` returns no ids of `${variable}`", level.name)))
}
