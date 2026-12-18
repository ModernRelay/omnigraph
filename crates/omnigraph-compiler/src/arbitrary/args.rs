//! Arguments of every kind and shape against every declared parameter type,
//! for the binding law (`omnigraph-gqt`'s `law_binding.rs`), which runs
//! every case, and the engine-versus-reference law, which applies one to
//! each generated read.
//!
//! The other generators draw an argument of its parameter's declared type,
//! so no law they feed can see a reader that binds a value its declaration
//! does not accept. This module draws the rest: a String for an integer, a
//! list for a scalar, a scalar for a list, a vector of another length, null
//! for a non-nullable declaration, a declaration with no argument, an
//! argument no declaration names, and the reserved clock name.
//!
//! Three finite lists carry the variation, so coverage is a property of the
//! lists and not of a draw: every declaration ([`Declaration::all`]) meets
//! every case ([`ArgCase::all`]), which holds every shape of written value
//! ([`ArgShape::ALL`]). A shape is a set of values that every declared type
//! judges alike, so the binding rule gives one verdict per declaration and
//! shape; the choice stream only varies the value inside the shape.

use super::Choices;
use crate::query::value::{Literal, NOW_PARAM_NAME};
use crate::types::{PropType, ScalarType};

/// A scalar kind a parameter is declared with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParamKind {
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
    Blob,
}

impl ParamKind {
    pub const ALL: [ParamKind; 11] = [
        ParamKind::String,
        ParamKind::Bool,
        ParamKind::I32,
        ParamKind::I64,
        ParamKind::U32,
        ParamKind::U64,
        ParamKind::F32,
        ParamKind::F64,
        ParamKind::Date,
        ParamKind::DateTime,
        ParamKind::Blob,
    ];

    pub fn spelling(self) -> &'static str {
        match self {
            ParamKind::String => "String",
            ParamKind::Bool => "Bool",
            ParamKind::I32 => "I32",
            ParamKind::I64 => "I64",
            ParamKind::U32 => "U32",
            ParamKind::U64 => "U64",
            ParamKind::F32 => "F32",
            ParamKind::F64 => "F64",
            ParamKind::Date => "Date",
            ParamKind::DateTime => "DateTime",
            ParamKind::Blob => "Blob",
        }
    }

    /// The property of [`BINDING_SCHEMA`]'s node type that holds this kind,
    /// which a read compares the parameter with. A `Blob` has none: no read
    /// reads one.
    pub fn property(self) -> Option<&'static str> {
        Some(match self {
            ParamKind::String => "s",
            ParamKind::Bool => "b",
            ParamKind::I32 => "i32",
            ParamKind::I64 => "i64",
            ParamKind::U32 => "u32",
            ParamKind::U64 => "u64",
            ParamKind::F32 => "f32",
            ParamKind::F64 => "f64",
            ParamKind::Date => "d",
            ParamKind::DateTime => "t",
            ParamKind::Blob => return None,
        })
    }

    /// A literal of the kind, as GQ text: a declaration's default. A `Blob`
    /// parameter declares none.
    fn default_text(self) -> Option<&'static str> {
        Some(match self {
            ParamKind::String => "\"omni\"",
            ParamKind::Bool => "true",
            ParamKind::I32 | ParamKind::I64 | ParamKind::U32 | ParamKind::U64 => "2",
            ParamKind::F32 | ParamKind::F64 => "0.5",
            ParamKind::Date => "date(\"2024-02-29\")",
            ParamKind::DateTime => "datetime(\"2024-02-29T12:30:00Z\")",
            ParamKind::Blob => return None,
        })
    }

    /// A value of the kind: the argument a declaration takes when the case
    /// is about something else.
    fn value(self) -> Literal {
        match self {
            ParamKind::String | ParamKind::Blob => Literal::String("omni".into()),
            ParamKind::Bool => Literal::Bool(true),
            ParamKind::I32 | ParamKind::I64 | ParamKind::U32 | ParamKind::U64 => {
                Literal::Integer(2)
            }
            ParamKind::F32 | ParamKind::F64 => Literal::Float(0.5),
            ParamKind::Date => Literal::Date("2024-02-29".into()),
            ParamKind::DateTime => Literal::DateTime("2024-02-29T12:30:00Z".into()),
        }
    }
}

/// How many values a declared type holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParamForm {
    /// `T`.
    One(ParamKind),
    /// `[T]`.
    Many(ParamKind),
    /// `Vector(VECTOR_DIM)`.
    Vector,
}

/// The dimension of the generated vector parameter.
pub const VECTOR_DIM: usize = 3;

/// One declared parameter: its type, whether it is nullable, and whether it
/// declares a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Declaration {
    pub form: ParamForm,
    pub nullable: bool,
    pub defaulted: bool,
}

impl Declaration {
    /// Every declaration the binding rule has a row for: each scalar kind,
    /// a list of each kind but `Blob` (a list of Blobs can be declared, and
    /// no value is a Blob in a list, so the rule gives it no row; the
    /// grammar has no list of vectors) and a vector, each nullable and not;
    /// and each scalar kind that has a literal, with a default.
    pub fn all() -> Vec<Declaration> {
        let mut forms: Vec<ParamForm> =
            ParamKind::ALL.iter().copied().map(ParamForm::One).collect();
        forms.extend(
            ParamKind::ALL
                .iter()
                .copied()
                .filter(|kind| *kind != ParamKind::Blob)
                .map(ParamForm::Many),
        );
        forms.push(ParamForm::Vector);
        let mut all = Vec::new();
        for defaulted in [false, true] {
            for form in &forms {
                let has_default =
                    matches!(form, ParamForm::One(kind) if kind.default_text().is_some());
                if defaulted && !has_default {
                    continue;
                }
                for nullable in [false, true] {
                    all.push(Declaration {
                        form: *form,
                        nullable,
                        defaulted,
                    });
                }
            }
        }
        all
    }

    /// The listed declaration with no default whose type is `ty`. `None`
    /// for a type the list does not hold: a list of Blobs, a vector of
    /// another dimension, an enum.
    pub fn of(ty: &PropType) -> Option<Declaration> {
        let kind = match ty.scalar {
            ScalarType::String => ParamKind::String,
            ScalarType::Bool => ParamKind::Bool,
            ScalarType::I32 => ParamKind::I32,
            ScalarType::I64 => ParamKind::I64,
            ScalarType::U32 => ParamKind::U32,
            ScalarType::U64 => ParamKind::U64,
            ScalarType::F32 => ParamKind::F32,
            ScalarType::F64 => ParamKind::F64,
            ScalarType::Date => ParamKind::Date,
            ScalarType::DateTime => ParamKind::DateTime,
            ScalarType::Blob => ParamKind::Blob,
            ScalarType::Vector(dim) => {
                return (!ty.list && dim as usize == VECTOR_DIM).then_some(Declaration {
                    form: ParamForm::Vector,
                    nullable: ty.nullable,
                    defaulted: false,
                });
            }
        };
        let form = if ty.list {
            ParamForm::Many(kind)
        } else {
            ParamForm::One(kind)
        };
        let declaration = Declaration {
            form,
            nullable: ty.nullable,
            defaulted: false,
        };
        (ty.enum_values.is_none() && Declaration::all().contains(&declaration))
            .then_some(declaration)
    }

    /// The declared type as GQ spells it, with its default: `I64`, `[Date]?`,
    /// `Vector(3)`, `I64? = 2`.
    pub fn spelling(&self) -> String {
        let ty = match self.form {
            ParamForm::One(kind) => kind.spelling().to_string(),
            ParamForm::Many(kind) => format!("[{}]", kind.spelling()),
            ParamForm::Vector => format!("Vector({VECTOR_DIM})"),
        };
        let nullable = if self.nullable { "?" } else { "" };
        match (self.defaulted, self.form) {
            (true, ParamForm::One(kind)) => {
                format!("{ty}{nullable} = {}", kind.default_text().unwrap_or(""))
            }
            _ => format!("{ty}{nullable}"),
        }
    }

    /// A value the declaration accepts.
    pub fn value(&self) -> Literal {
        match self.form {
            ParamForm::One(kind) => kind.value(),
            ParamForm::Many(kind) => Literal::List(vec![kind.value()]),
            ParamForm::Vector => Literal::List(vec![Literal::Float(0.5); VECTOR_DIM]),
        }
    }

    /// The predicate that compares the parameter with the property of its
    /// kind: equality, or membership for a list. `None` where no property
    /// holds the kind (a `Blob`) or no comparison takes the form (a vector).
    fn comparison(&self) -> Option<String> {
        match self.form {
            ParamForm::One(kind) => Some(format!("$n.{} = $x", kind.property()?)),
            ParamForm::Many(kind) => Some(format!("$n.{} in $x", kind.property()?)),
            ParamForm::Vector => None,
        }
    }

    /// The uses a read can make of the parameter, [`ParamUse::Unused`]
    /// first.
    pub fn uses(&self) -> Vec<ParamUse> {
        ParamUse::ALL
            .into_iter()
            .filter(|usage| match usage {
                ParamUse::Unused => true,
                ParamUse::Compared => self.comparison().is_some(),
                // A Blob is not a read value.
                ParamUse::Returned => self.form != ParamForm::One(ParamKind::Blob),
            })
            .collect()
    }
}

/// What a read does with the parameter under test. Binding judges the
/// argument the same under each (invariant 9), and each shows the bound
/// value another way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParamUse {
    /// The read never reads it: only the refusal shows.
    Unused,
    /// A test of the read's `match` compares it with a stored property.
    Compared,
    /// The read returns it, so every row holds the bound value itself.
    Returned,
}

impl ParamUse {
    pub const ALL: [ParamUse; 3] = [ParamUse::Unused, ParamUse::Compared, ParamUse::Returned];
}

/// One shape of written argument: a set of values every declared type judges
/// alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArgShape {
    Null,
    Bool,
    /// A String that spells no number and no date.
    Text,
    /// A String of decimal digits.
    Digits,
    /// A String that spells a date.
    DateText,
    Zero,
    /// An integer from 1 to 100.
    SmallInt,
    /// An integer from -100 to -1.
    NegativeInt,
    /// An integer above `I32`'s range and within `U32`'s.
    AboveI32,
    /// An integer above `U32`'s range and within `I64`'s.
    AboveU32,
    /// An integer above `I64`'s range and within `U64`'s.
    AboveI64,
    /// An integer below `I32`'s range and within `I64`'s.
    BelowI32,
    /// A positive integer within `I64`'s range whose nearest binary32 is not the
    /// nearest binary32 of its nearest binary64: rounding it twice to `F32`
    /// gives another value than rounding it once.
    DoubleRoundingInteger,
    /// A float with no fractional part, from 0 to 100.
    WholeFloat,
    NegativeZero,
    /// A float with no fractional part, from -100 to -1.
    NegativeWholeFloat,
    /// A float with a fractional part.
    FractionalFloat,
    /// A float with no fractional part above every integer type's range,
    /// finite in binary32.
    HugeWholeFloat,
    /// A finite float whose nearest binary32 is not finite.
    FloatAboveF32,
    Infinity,
    NaN,
    /// A `Date` literal whose spelling is a date.
    Date,
    /// A `Date` literal whose spelling is no date.
    MisspelledDate,
    /// A `Date` literal shaped as a date that names no day.
    ImpossibleDate,
    /// A `Date` literal that carries a time of day.
    TimedDate,
    /// A `DateTime` literal whose spelling is an instant.
    DateTime,
    /// A `DateTime` literal with milliseconds.
    DateTimeMillis,
    /// A `DateTime` literal finer than a millisecond.
    SubMillisecondDateTime,
    /// A `DateTime` literal that spells a day and no time of day.
    DayDateTime,
    /// A `DateTime` literal whose spelling is no instant.
    MisspelledDateTime,
    EmptyList,
    ListOfNull,
    Strings,
    /// Three integers from 1 to 100: also a vector of the generated
    /// dimension.
    Integers,
    IntegersWithNull,
    IntegersAboveI32,
    NegativeIntegers,
    /// Three finite floats with fractional parts.
    Floats,
    /// Two finite floats: one short of the generated vector's dimension.
    TwoFloats,
    WholeFloats,
    FloatsWithNull,
    FloatsWithInfinity,
    FloatsWithText,
    Bools,
    Dates,
    DatesWithNull,
    DatesWithMisspelling,
    DateTimes,
    DateTimesWithNull,
    /// A list that holds a list.
    NestedList,
}

impl ArgShape {
    pub const ALL: [ArgShape; 50] = [
        ArgShape::Null,
        ArgShape::Bool,
        ArgShape::Text,
        ArgShape::Digits,
        ArgShape::DateText,
        ArgShape::Zero,
        ArgShape::SmallInt,
        ArgShape::NegativeInt,
        ArgShape::AboveI32,
        ArgShape::AboveU32,
        ArgShape::AboveI64,
        ArgShape::BelowI32,
        ArgShape::DoubleRoundingInteger,
        ArgShape::WholeFloat,
        ArgShape::NegativeZero,
        ArgShape::NegativeWholeFloat,
        ArgShape::FractionalFloat,
        ArgShape::HugeWholeFloat,
        ArgShape::FloatAboveF32,
        ArgShape::Infinity,
        ArgShape::NaN,
        ArgShape::Date,
        ArgShape::MisspelledDate,
        ArgShape::ImpossibleDate,
        ArgShape::TimedDate,
        ArgShape::DateTime,
        ArgShape::DateTimeMillis,
        ArgShape::SubMillisecondDateTime,
        ArgShape::DayDateTime,
        ArgShape::MisspelledDateTime,
        ArgShape::EmptyList,
        ArgShape::ListOfNull,
        ArgShape::Strings,
        ArgShape::Integers,
        ArgShape::IntegersWithNull,
        ArgShape::IntegersAboveI32,
        ArgShape::NegativeIntegers,
        ArgShape::Floats,
        ArgShape::TwoFloats,
        ArgShape::WholeFloats,
        ArgShape::FloatsWithNull,
        ArgShape::FloatsWithInfinity,
        ArgShape::FloatsWithText,
        ArgShape::Bools,
        ArgShape::Dates,
        ArgShape::DatesWithNull,
        ArgShape::DatesWithMisspelling,
        ArgShape::DateTimes,
        ArgShape::DateTimesWithNull,
        ArgShape::NestedList,
    ];

    /// The shape's name in the law's tables.
    pub fn name(self) -> &'static str {
        match self {
            ArgShape::Null => "null",
            ArgShape::Bool => "bool",
            ArgShape::Text => "text",
            ArgShape::Digits => "digits",
            ArgShape::DateText => "date_text",
            ArgShape::Zero => "zero",
            ArgShape::SmallInt => "small_int",
            ArgShape::NegativeInt => "negative_int",
            ArgShape::AboveI32 => "above_i32",
            ArgShape::AboveU32 => "above_u32",
            ArgShape::AboveI64 => "above_i64",
            ArgShape::BelowI32 => "below_i32",
            ArgShape::DoubleRoundingInteger => "double_rounding_integer",
            ArgShape::WholeFloat => "whole_float",
            ArgShape::NegativeZero => "negative_zero",
            ArgShape::NegativeWholeFloat => "negative_whole_float",
            ArgShape::FractionalFloat => "fractional_float",
            ArgShape::HugeWholeFloat => "huge_whole_float",
            ArgShape::FloatAboveF32 => "float_above_f32",
            ArgShape::Infinity => "infinity",
            ArgShape::NaN => "nan",
            ArgShape::Date => "date",
            ArgShape::MisspelledDate => "misspelled_date",
            ArgShape::ImpossibleDate => "impossible_date",
            ArgShape::TimedDate => "timed_date",
            ArgShape::DateTime => "datetime",
            ArgShape::DateTimeMillis => "datetime_millis",
            ArgShape::SubMillisecondDateTime => "sub_millisecond_datetime",
            ArgShape::DayDateTime => "day_datetime",
            ArgShape::MisspelledDateTime => "misspelled_datetime",
            ArgShape::EmptyList => "empty_list",
            ArgShape::ListOfNull => "list_of_null",
            ArgShape::Strings => "strings",
            ArgShape::Integers => "integers",
            ArgShape::IntegersWithNull => "integers_with_null",
            ArgShape::IntegersAboveI32 => "integers_above_i32",
            ArgShape::NegativeIntegers => "negative_integers",
            ArgShape::Floats => "floats",
            ArgShape::TwoFloats => "two_floats",
            ArgShape::WholeFloats => "whole_floats",
            ArgShape::FloatsWithNull => "floats_with_null",
            ArgShape::FloatsWithInfinity => "floats_with_infinity",
            ArgShape::FloatsWithText => "floats_with_text",
            ArgShape::Bools => "bools",
            ArgShape::Dates => "dates",
            ArgShape::DatesWithNull => "dates_with_null",
            ArgShape::DatesWithMisspelling => "dates_with_misspelling",
            ArgShape::DateTimes => "datetimes",
            ArgShape::DateTimesWithNull => "datetimes_with_null",
            ArgShape::NestedList => "nested_list",
        }
    }

    /// A value of the shape. The first choice is the value the law's seed
    /// rows hold where the shape has one, so a read that binds it returns a
    /// row.
    pub fn literal(self, c: &mut Choices) -> Literal {
        let int = Literal::Integer;
        let float = Literal::Float;
        let text = |s: &str| Literal::String(s.to_string());
        let date = |s: &str| Literal::Date(s.to_string());
        let instant = |s: &str| Literal::DateTime(s.to_string());
        let small = |c: &mut Choices| [2, 1, 7, 100][c.below(4)];
        let fraction = |c: &mut Choices| [0.5, 1.5, 2.25, -0.75][c.below(4)];
        match self {
            ArgShape::Null => Literal::Null,
            ArgShape::Bool => Literal::Bool(c.below(2) == 0),
            ArgShape::Text => text(["omni", "", "two", "é"][c.below(4)]),
            ArgShape::Digits => text(["2", "0", "-1", "007"][c.below(4)]),
            ArgShape::DateText => text(["2024-02-29", "2023-12-31"][c.below(2)]),
            ArgShape::Zero => int(0),
            ArgShape::SmallInt => int(small(c)),
            ArgShape::NegativeInt => int([-1, -2, -100][c.below(3)]),
            ArgShape::AboveI32 => int([
                i128::from(i32::MAX) + 1,
                i128::from(u32::MAX),
                3_000_000_000,
            ][c.below(3)]),
            ArgShape::AboveU32 => {
                int([i128::from(u32::MAX) + 1, i128::from(i64::MAX), 1 << 40][c.below(3)])
            }
            ArgShape::AboveI64 => int([i128::from(i64::MAX) + 1, i128::from(u64::MAX)][c.below(2)]),
            ArgShape::BelowI32 => int([i128::from(i32::MIN) - 1, i128::from(i64::MIN)][c.below(2)]),
            // 2^62 + 2^38 + 1 rounds once to 2^62 + 2^39; through binary64
            // it is 2^62 + 2^38, a binary32 tie that rounds to even, 2^62.
            // 2^61 + 2^37 + 1 does the same an octave lower. Both are
            // positive, so every integer type judges them alike.
            ArgShape::DoubleRoundingInteger => {
                int([(1 << 62) + (1 << 38) + 1, (1 << 61) + (1 << 37) + 1][c.below(2)])
            }
            ArgShape::WholeFloat => float([2.0, 0.0, 1.0, 100.0][c.below(4)]),
            ArgShape::NegativeZero => float(-0.0),
            ArgShape::NegativeWholeFloat => float([-1.0, -2.0, -100.0][c.below(3)]),
            ArgShape::FractionalFloat => float(fraction(c)),
            ArgShape::HugeWholeFloat => float([18_446_744_073_709_551_616.0, 1e30][c.below(2)]),
            ArgShape::FloatAboveF32 => float([1e300, -1e300, f64::MAX][c.below(3)]),
            ArgShape::Infinity => float([f64::INFINITY, f64::NEG_INFINITY][c.below(2)]),
            ArgShape::NaN => float(f64::NAN),
            ArgShape::Date => date(["2024-02-29", "2023-12-31", "2024-01-01"][c.below(3)]),
            ArgShape::MisspelledDate => date(["soon", "", "29/02/2024"][c.below(3)]),
            ArgShape::ImpossibleDate => date(["2023-02-30", "2024-13-01"][c.below(2)]),
            ArgShape::TimedDate => {
                date(["2024-02-29T12:30:00Z", "2024-02-29 00:00:00"][c.below(2)])
            }
            ArgShape::DateTime => {
                instant(["2024-02-29T12:30:00Z", "2023-12-31T23:59:59Z"][c.below(2)])
            }
            ArgShape::DateTimeMillis => {
                instant(["2024-02-29T12:30:00.250Z", "2024-01-01T00:00:00.001Z"][c.below(2)])
            }
            ArgShape::SubMillisecondDateTime => {
                instant(["2024-02-29T12:30:00.0001Z", "2024-02-29T12:30:00.123456Z"][c.below(2)])
            }
            ArgShape::DayDateTime => instant(["2024-02-29", "2023-12-31"][c.below(2)]),
            ArgShape::MisspelledDateTime => instant(["noon", "", "29/02/2024 12:30"][c.below(3)]),
            ArgShape::EmptyList => Literal::List(Vec::new()),
            ArgShape::ListOfNull => Literal::List(vec![Literal::Null]),
            ArgShape::Strings => Literal::List(vec![text("omni"), text("b")]),
            ArgShape::Integers => Literal::List(vec![int(small(c)), int(1), int(7)]),
            ArgShape::IntegersWithNull => Literal::List(vec![int(small(c)), Literal::Null]),
            ArgShape::IntegersAboveI32 => {
                Literal::List(vec![int(2), int(i128::from(i32::MAX) + 1)])
            }
            ArgShape::NegativeIntegers => Literal::List(vec![int(-1), int(2)]),
            ArgShape::Floats => Literal::List(vec![float(fraction(c)), float(1.5), float(-2.5)]),
            ArgShape::TwoFloats => Literal::List(vec![float(fraction(c)), float(1.5)]),
            ArgShape::WholeFloats => Literal::List(vec![float(2.0), float(1.0), float(7.0)]),
            ArgShape::FloatsWithNull => Literal::List(vec![float(0.5), Literal::Null, float(1.5)]),
            ArgShape::FloatsWithInfinity => {
                Literal::List(vec![float(0.5), float(f64::INFINITY), float(1.5)])
            }
            ArgShape::FloatsWithText => Literal::List(vec![float(0.5), text("x"), float(1.5)]),
            ArgShape::Bools => Literal::List(vec![Literal::Bool(true), Literal::Bool(false)]),
            ArgShape::Dates => Literal::List(vec![date("2024-02-29"), date("2023-12-31")]),
            ArgShape::DatesWithNull => Literal::List(vec![date("2024-02-29"), Literal::Null]),
            ArgShape::DatesWithMisspelling => Literal::List(vec![date("2024-02-29"), date("soon")]),
            ArgShape::DateTimes => Literal::List(vec![
                instant("2024-02-29T12:30:00Z"),
                instant("2023-12-31T23:59:59Z"),
            ]),
            ArgShape::DateTimesWithNull => {
                Literal::List(vec![instant("2024-02-29T12:30:00Z"), Literal::Null])
            }
            ArgShape::NestedList => Literal::List(vec![Literal::List(vec![int(1)])]),
        }
    }
}

/// What a case does with the declaration under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArgCase {
    /// Its argument is a value of the shape.
    Written(ArgShape),
    /// It has no argument.
    Missing,
    /// Its argument is a value it accepts, and an argument no declaration
    /// names holds a value of the shape.
    Extra(ArgShape),
    /// Its argument is a value it accepts, and the reserved name `now()`
    /// reads is bound too.
    Clock,
}

/// The row of the binding table that holds an undeclared argument's
/// verdicts: they do not depend on the declarations beside it.
pub const UNDECLARED_ROW: &str = "(an undeclared argument)";
/// The row that holds the verdict for binding the clock's reserved name.
pub const CLOCK_ROW: &str = "(the clock's reserved name)";
/// The name the undeclared argument is written under.
const UNDECLARED_NAME: &str = "undeclared";

impl ArgCase {
    /// Every case: each shape as the argument and as an undeclared one, no
    /// argument, and the clock.
    pub fn all() -> Vec<ArgCase> {
        let mut all: Vec<ArgCase> = ArgShape::ALL
            .iter()
            .copied()
            .map(ArgCase::Written)
            .collect();
        all.push(ArgCase::Missing);
        all.extend(ArgShape::ALL.iter().copied().map(ArgCase::Extra));
        all.push(ArgCase::Clock);
        all
    }

    /// Whether the case writes the declaration's own argument, so its
    /// verdict depends on the declaration.
    pub fn concerns_the_declaration(&self) -> bool {
        matches!(self, ArgCase::Written(_) | ArgCase::Missing)
    }

    /// The case's cell in the binding table, for a parameter declared as
    /// `declaration` spells: the row and the name in it.
    pub fn cell(&self, declaration: &str) -> (String, String) {
        match self {
            ArgCase::Written(shape) => (declaration.to_string(), shape.name().to_string()),
            ArgCase::Missing => (declaration.to_string(), "missing".to_string()),
            ArgCase::Extra(shape) => (UNDECLARED_ROW.to_string(), shape.name().to_string()),
            ArgCase::Clock => (CLOCK_ROW.to_string(), "bound".to_string()),
        }
    }

    /// Applies the case to `params`, arguments their read accepts, for the
    /// declared parameter `name` (without its `$`), drawing values from `c`.
    pub fn apply(&self, c: &mut Choices, name: &str, params: &mut Vec<(String, Literal)>) {
        match self {
            ArgCase::Written(shape) => {
                params.retain(|(written, _)| written != name);
                params.push((name.to_string(), shape.literal(c)));
            }
            ArgCase::Missing => params.retain(|(written, _)| written != name),
            ArgCase::Extra(shape) => params.push((UNDECLARED_NAME.to_string(), shape.literal(c))),
            ArgCase::Clock => params.push((
                NOW_PARAM_NAME.to_string(),
                Literal::DateTime("2024-02-29T12:30:00Z".into()),
            )),
        }
    }
}

/// The schema the binding law's reads run over: one node type holding a
/// property of every scalar kind a read can compare a parameter with.
pub const BINDING_SCHEMA: &str = "node A {
    k: String @key
    s: String?
    b: Bool?
    i32: I32?
    i64: I64?
    u32: U32?
    u64: U64?
    f32: F32?
    f64: F64?
    d: Date?
    t: DateTime?
}
";

/// The rows of [`BINDING_SCHEMA`]: one holding the first value of every
/// shape a declaration accepts, one holding other values, one holding nulls.
pub const BINDING_SEED: &str = r#"{"type":"A","data":{"k":"first","s":"omni","b":true,"i32":2,"i64":2,"u32":2,"u64":2,"f32":0.5,"f64":0.5,"d":"2024-02-29","t":"2024-02-29T12:30:00Z"}}
{"type":"A","data":{"k":"other","s":"b","b":false,"i32":7,"i64":7,"u32":7,"u64":7,"f32":1.5,"f64":1.5,"d":"2023-12-31","t":"2023-12-31T23:59:59Z"}}
{"type":"A","data":{"k":"none"}}"#;

/// One generated binding case: a read over [`BINDING_SCHEMA`] that declares
/// the parameter under test as `$x`, and its arguments.
#[derive(Debug, Clone)]
pub struct GenBinding {
    pub declaration: Declaration,
    pub case: ArgCase,
    pub usage: ParamUse,
    /// The read's text: one declaration named `q`.
    pub source: String,
    pub params: Vec<(String, Literal)>,
}

impl GenBinding {
    /// The case for `declaration` in a read that makes `usage` of the
    /// parameter (one of [`Declaration::uses`]), its values drawn from `c`.
    pub fn generate(
        c: &mut Choices,
        declaration: Declaration,
        case: ArgCase,
        usage: ParamUse,
    ) -> Self {
        let condition = match usage {
            ParamUse::Compared => declaration.comparison(),
            ParamUse::Unused | ParamUse::Returned => None,
        }
        .map_or(String::new(), |comparison| format!(", {comparison}"));
        let returned = match usage {
            ParamUse::Returned => ", $x as $value",
            ParamUse::Unused | ParamUse::Compared => "",
        };
        let source = format!(
            "query q($x: {}) {{\n  match {{ $n: A{condition} }}\n  return {{ $n.k as $k{returned} }}\n}}",
            declaration.spelling(),
        );
        let mut params = vec![("x".to_string(), declaration.value())];
        case.apply(c, "x", &mut params);
        Self {
            declaration,
            case,
            usage,
            source,
            params,
        }
    }

    /// The case's cell in the binding table.
    pub fn cell(&self) -> (String, String) {
        self.case.cell(&self.declaration.spelling())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::build_catalog;
    use crate::query::check::check_source;
    use crate::schema::parser::parse_schema;

    /// Every declaration's read type-checks under every use it lists: the
    /// law never meets a compile-time refusal, so each case is a judgment of
    /// binding.
    #[test]
    fn every_generated_binding_read_type_checks() {
        let catalog = build_catalog(&parse_schema(BINDING_SCHEMA).unwrap()).unwrap();
        for declaration in Declaration::all() {
            for usage in declaration.uses() {
                let case = GenBinding::generate(
                    &mut Choices::new(&[]),
                    declaration,
                    ArgCase::Missing,
                    usage,
                );
                let checked = check_source(&catalog, &case.source)
                    .unwrap_or_else(|d| panic!("{}: {}: {}", case.source, d.code, d.message));
                for (name, outcome) in checked {
                    if let Err(d) = outcome {
                        panic!("`{name}` of {}: {}: {}", case.source, d.code, d.message);
                    }
                }
            }
        }
    }

    /// A declared type is found again in the list: the row a law files a
    /// parameter under is the one its declaration spells.
    #[test]
    fn a_declared_type_names_its_listed_declaration() {
        for declaration in Declaration::all() {
            if declaration.defaulted {
                continue;
            }
            let spelling = declaration.spelling();
            let (name, nullable) = match spelling.strip_suffix('?') {
                Some(name) => (name, true),
                None => (spelling.as_str(), false),
            };
            let ty = PropType::from_param_type_name(name, nullable).unwrap();
            assert_eq!(Declaration::of(&ty), Some(declaration), "{spelling}");
        }
        for unlisted in ["[Blob]", "Vector(4)"] {
            let ty = PropType::from_param_type_name(unlisted, false).unwrap();
            assert_eq!(Declaration::of(&ty), None, "{unlisted}");
        }
    }

    /// The lists are what coverage rests on: no shape, name or declaration
    /// is listed twice, and every shape is drawn as an argument and as an
    /// undeclared one.
    #[test]
    fn the_shape_and_declaration_lists_hold_each_entry_once() {
        let mut names: Vec<&str> = ArgShape::ALL.iter().map(|shape| shape.name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), ArgShape::ALL.len());
        let mut spellings: Vec<String> = Declaration::all()
            .iter()
            .map(Declaration::spelling)
            .collect();
        let count = spellings.len();
        spellings.sort();
        spellings.dedup();
        assert_eq!(spellings.len(), count);
        assert_eq!(ArgCase::all().len(), 2 * ArgShape::ALL.len() + 2);
    }
}
