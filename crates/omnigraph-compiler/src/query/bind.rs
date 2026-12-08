//! The one parameter binder. Every reader of a read or a write, the engine
//! and the reference interpreter alike, binds its arguments here, so no two
//! readers can accept different values or read one value differently.
//!
//! Binding gives each declaration its value: the supplied one, else its
//! declared default, else null for a nullable declaration; an omitted
//! required one is refused. It validates every declaration, unused ones
//! included, and rewrites each accepted value to its declared type's one
//! canonical literal: an integer type holds `Literal::Integer`, `F32` and
//! `F64` hold `Literal::Float` (an `F32` already rounded to single
//! precision), and a vector holds its elements as `F32` floats. A reader
//! maps a canonical literal to its own representation and converts nothing.

use std::collections::hash_map::Entry;

use crate::ir::{IRParam, ParamMap};
use crate::query::value::{Literal, NOW_PARAM_NAME};
use crate::types::{
    ExprType, PropType, ScalarType, check_datetime_literal, date_literal_days,
    datetime_literal_millis,
};

/// One declared parameter as the binder reads it.
#[derive(Debug, Clone)]
pub struct Declaration<'a> {
    name: &'a str,
    ty: ExprType,
    /// The declared type as the query spells it, without `?`.
    spelling: String,
    default: Option<&'a Literal>,
}

impl<'a> Declaration<'a> {
    /// The declaration the compiler resolved for a lowered read or write.
    pub fn of(param: &'a IRParam) -> Self {
        Self {
            name: &param.declaration.name,
            ty: param.ty.clone(),
            spelling: param.declaration.type_name.clone(),
            default: param.declaration.default.as_ref(),
        }
    }

    /// A core read's declaration: its name, its declared type and its
    /// default.
    pub fn new(name: &'a str, ty: &PropType, default: Option<&'a Literal>) -> Self {
        let ty = ExprType::from_prop(ty);
        Self {
            name,
            spelling: ty.spelling().trim_end_matches('?').to_string(),
            ty,
            default,
        }
    }
}

/// Arguments the binder accepted, each at its declaration's canonical
/// literal, with `now()` bound. Only [`bind`] builds one.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundParams(ParamMap);

impl BoundParams {
    pub fn get(&self, name: &str) -> Option<&Literal> {
        self.0.get(name)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &Literal)> {
        self.0.iter()
    }

    pub fn into_map(self) -> ParamMap {
        self.0
    }
}

/// Bind `supplied` to `declared`, with `now()` bound to `now`. A supplied
/// value under `now()`'s reserved name is refused. A supplied name no
/// declaration names is kept as given and not judged: no read can refer to
/// it. The error is the refusal's message, naming the parameter.
pub fn bind(
    declared: &[Declaration<'_>],
    supplied: &ParamMap,
    now: Literal,
) -> Result<BoundParams, String> {
    let mut values = supplied.clone();
    for declaration in declared {
        if let Entry::Vacant(entry) = values.entry(declaration.name.to_string()) {
            if let Some(default) = declaration.default {
                entry.insert(default.clone());
            } else if declaration.ty.nullable() {
                entry.insert(Literal::Null);
            } else {
                return Err(format!("parameter '{}' not provided", declaration.name));
            }
        }
    }
    if values.contains_key(NOW_PARAM_NAME) {
        return Err(format!(
            "param '{NOW_PARAM_NAME}': reserved for now() and cannot be bound"
        ));
    }
    values.insert(NOW_PARAM_NAME.to_string(), now);
    for declaration in declared {
        let value = &values[declaration.name];
        let canonical = bind_value(value, &declaration.ty, &declaration.spelling)
            .map_err(|error| format!("param '{}': {error}", declaration.name))?;
        values.insert(declaration.name.to_string(), canonical);
    }
    Ok(BoundParams(values))
}

/// `value` at type `ty` (spelled `spelling`, without `?`): its canonical
/// literal, or the reason the type does not hold it. A replayed plan checks
/// a retained value with this same rule.
pub fn bind_value(value: &Literal, ty: &ExprType, spelling: &str) -> Result<Literal, String> {
    let ExprType::Value {
        scalar,
        list,
        nullable,
    } = ty
    else {
        return Err(format!("a parameter cannot hold a {}", ty.spelling()));
    };
    let (scalar, list, nullable) = (*scalar, *list, *nullable);
    if matches!(scalar, ScalarType::Blob) && !list {
        return if matches!(value, Literal::String(_)) || nullable && matches!(value, Literal::Null)
        {
            Ok(value.clone())
        } else {
            Err(format!("expected blob URI string, got {value:?}"))
        };
    }
    if matches!(scalar, ScalarType::Vector(_))
        && let Literal::List(items) = value
        && items
            .iter()
            .any(|item| !matches!(item, Literal::Integer(_) | Literal::Float(_)))
    {
        return Err("vector element is not numeric".to_string());
    }
    let scalar_matches = |item: &Literal| match item {
        Literal::Date(_) => matches!(scalar, ScalarType::Date),
        Literal::DateTime(_) => matches!(scalar, ScalarType::DateTime),
        Literal::Null => nullable,
        _ => false,
    };
    let date_shape = if matches!(scalar, ScalarType::Date | ScalarType::DateTime) {
        match value {
            Literal::List(items) if list => items.iter().all(|item| {
                scalar_matches(item)
                    && !(matches!(scalar, ScalarType::DateTime) && matches!(item, Literal::Null))
            }),
            Literal::Null => nullable,
            _ => !list && scalar_matches(value),
        }
    } else {
        !matches!(value, Literal::Null) || nullable
    };
    if !date_shape {
        return Err(format!("expected {spelling}, got {value:?}"));
    }
    if matches!(value, Literal::Null) {
        return if nullable {
            Ok(Literal::Null)
        } else {
            Err(format!("expected {}, got null", ty.spelling()))
        };
    }
    if list || matches!(scalar, ScalarType::Vector(_)) {
        let Literal::List(items) = value else {
            return Err(format!("expected {}, got {value:?}", ty.spelling()));
        };
        let child = if matches!(scalar, ScalarType::Vector(_)) {
            ScalarType::F32
        } else {
            scalar
        };
        let items = items
            .iter()
            .map(|item| bind_scalar(item, child))
            .collect::<Result<Vec<_>, _>>()?;
        if let ScalarType::Vector(dim) = scalar {
            if i32::try_from(dim).is_err() {
                return Err("invalid vector dimension".to_string());
            }
            if dim == 0 || items.len() != dim as usize {
                return Err(format!(
                    "expected Vector({dim}), got {} elements",
                    items.len()
                ));
            }
        }
        return Ok(Literal::List(items));
    }
    bind_scalar(value, scalar)
}

/// One scalar value at `scalar`: an integer type takes an integer, or a
/// float that is finite, whole and in range; a float type takes any number,
/// finite at its precision; every other type takes its own literal only.
fn bind_scalar(literal: &Literal, scalar: ScalarType) -> Result<Literal, String> {
    if matches!(literal, Literal::Null) {
        return Ok(Literal::Null);
    }
    let mismatch = || format!("expected {scalar}, got {literal:?}");
    let out_of_range = || format!("value {literal:?} exceeds {scalar} range");
    let integer = |min: i128, upper: i128| -> Result<Literal, String> {
        let value = match literal {
            Literal::Integer(value) => *value,
            // A float binds to an integer type only when it is one: whole,
            // finite and in range. `upper` is a power of two, exact in f64.
            Literal::Float(value)
                if value.is_finite()
                    && value.fract() == 0.0
                    && *value >= min as f64
                    && *value < upper as f64 =>
            {
                *value as i128
            }
            Literal::Float(_) => return Err(out_of_range()),
            _ => return Err(mismatch()),
        };
        if value < min || value >= upper {
            return Err(out_of_range());
        }
        Ok(Literal::Integer(value))
    };
    match scalar {
        ScalarType::String => match literal {
            Literal::String(_) => Ok(literal.clone()),
            _ => Err(mismatch()),
        },
        ScalarType::Bool => match literal {
            Literal::Bool(_) => Ok(literal.clone()),
            _ => Err(mismatch()),
        },
        ScalarType::I32 => integer(i128::from(i32::MIN), 1 << 31),
        ScalarType::I64 => integer(i128::from(i64::MIN), 1 << 63),
        ScalarType::U32 => integer(0, 1 << 32),
        ScalarType::U64 => integer(0, 1 << 64),
        ScalarType::F32 => {
            // Rounded once, from the exact value, to single precision.
            let value = match literal {
                Literal::Integer(value) => *value as f32,
                Literal::Float(value) if value.is_finite() => *value as f32,
                Literal::Float(_) => return Err(out_of_range()),
                _ => return Err(mismatch()),
            };
            if !value.is_finite() {
                return Err(out_of_range());
            }
            Ok(Literal::Float(f64::from(value)))
        }
        ScalarType::F64 => match literal {
            Literal::Integer(value) => Ok(Literal::Float(*value as f64)),
            Literal::Float(value) if value.is_finite() => Ok(Literal::Float(*value)),
            Literal::Float(_) => Err(out_of_range()),
            _ => Err(mismatch()),
        },
        ScalarType::Date => match literal {
            Literal::Date(value) => date_literal_days(value).map(|_| literal.clone()),
            _ => Err(mismatch()),
        },
        ScalarType::DateTime => match literal {
            Literal::DateTime(value) => {
                check_datetime_literal(value)?;
                datetime_literal_millis(value).map(|_| literal.clone())
            }
            _ => Err(mismatch()),
        },
        ScalarType::Vector(_) | ScalarType::Blob => Err(mismatch()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declared(scalar: ScalarType) -> (String, PropType) {
        ("n".to_string(), PropType::scalar(scalar, false))
    }

    fn bind_one(scalar: ScalarType, value: Literal) -> Result<Literal, String> {
        let (name, ty) = declared(scalar);
        let declarations = [Declaration::new(&name, &ty, None)];
        let supplied = ParamMap::from([(name.clone(), value)]);
        bind(
            &declarations,
            &supplied,
            Literal::DateTime("2026-01-01T00:00:00Z".into()),
        )
        .map(|bound| bound.get(&name).unwrap().clone())
    }

    /// A value of another kind never binds: a string is not an integer, and
    /// a fractional float is not one either.
    #[test]
    fn a_value_of_another_kind_is_refused() {
        for (scalar, value) in [
            (ScalarType::I64, Literal::String("2".into())),
            (ScalarType::I64, Literal::Float(2.5)),
            (ScalarType::I32, Literal::Bool(true)),
            (ScalarType::F64, Literal::String("2.5".into())),
            (ScalarType::String, Literal::Integer(2)),
            (ScalarType::Date, Literal::String("2026-01-01".into())),
            (ScalarType::U64, Literal::Integer(-1)),
            (ScalarType::I64, Literal::Float(f64::NAN)),
        ] {
            assert!(
                bind_one(scalar, value.clone()).is_err(),
                "{value:?} bound to {scalar}"
            );
        }
    }

    /// Each accepted value is its type's one canonical literal.
    #[test]
    fn an_accepted_value_is_canonical() {
        for (scalar, value, canonical) in [
            (ScalarType::I64, Literal::Integer(2), Literal::Integer(2)),
            (ScalarType::I64, Literal::Float(2.0), Literal::Integer(2)),
            (ScalarType::F64, Literal::Integer(2), Literal::Float(2.0)),
            (
                ScalarType::F32,
                Literal::Float(0.1),
                Literal::Float(f64::from(0.1_f32)),
            ),
        ] {
            assert_eq!(bind_one(scalar, value), Ok(canonical));
        }
        // An integer binds to `F32` rounded once to single precision, never
        // through `F64` first: here the two roundings differ.
        let integer = (1_i128 << 60) + (1 << 36) + 1;
        let once = f64::from(integer as f32);
        assert_ne!(once, f64::from(integer as f64 as f32));
        assert_eq!(
            bind_one(ScalarType::F32, Literal::Integer(integer)),
            Ok(Literal::Float(once))
        );
    }

    #[test]
    fn omitted_declarations_take_their_default_or_null_and_now_is_reserved() {
        let ty = PropType::scalar(ScalarType::I64, false);
        let nullable = PropType::scalar(ScalarType::I64, true);
        let two = Literal::Integer(2);
        let declarations = [
            Declaration::new("a", &ty, Some(&two)),
            Declaration::new("b", &nullable, None),
        ];
        let now = Literal::DateTime("2026-01-01T00:00:00Z".into());
        let bound = bind(&declarations, &ParamMap::new(), now.clone()).unwrap();
        assert_eq!(bound.get("a"), Some(&two));
        assert_eq!(bound.get("b"), Some(&Literal::Null));
        assert_eq!(bound.get(NOW_PARAM_NAME), Some(&now));
        let required = [Declaration::new("c", &ty, None)];
        assert_eq!(
            bind(&required, &ParamMap::new(), now.clone()),
            Err("parameter 'c' not provided".to_string())
        );
        let reserved = ParamMap::from([(NOW_PARAM_NAME.to_string(), now.clone())]);
        assert!(bind(&[], &reserved, now.clone()).is_err());
    }

    /// An argument no declaration names is kept as given and not judged,
    /// whatever it holds: a `Date` with a time of day and a `DateTime` finer
    /// than a millisecond bind no differently from a misspelled one.
    #[test]
    fn an_undeclared_argument_is_kept_and_not_judged() {
        let now = Literal::DateTime("2026-01-01T00:00:00Z".into());
        for written in [
            Literal::Date("2024-02-29T12:30:00Z".into()),
            Literal::DateTime("2024-02-29T12:30:00.123456Z".into()),
            Literal::DateTime("noon".into()),
            Literal::List(vec![Literal::Date("2024-02-29 00:00:00".into())]),
        ] {
            let supplied = ParamMap::from([("undeclared".to_string(), written.clone())]);
            let bound = bind(&[], &supplied, now.clone())
                .unwrap_or_else(|error| panic!("{written:?}: {error}"));
            assert_eq!(bound.get("undeclared"), Some(&written));
        }
    }
}
