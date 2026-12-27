//! Internal encodings shared between Omnigraph processes. A format's readers,
//! writers and documentation all name the same version constants. The owning
//! crate still owns its codec, validation, and permitted transitions.
//!
//! Locations distinguish separately versioned objects inside another format
//! from files. A locator describes the existing encoding, including versions
//! that are part of a magic string.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Location {
    Graph(&'static str),
    Cluster(&'static str),
    Operator(&'static str),
    Artifact(&'static str),
    Nested(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Locator {
    Json(&'static str),
    Metadata(&'static str),
    Prefix(&'static str),
    Magic(&'static [u8; 8]),
    MagicU32(&'static [u8; 8]),
    Custom(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifetime {
    Process,
    Rewritten,
    Immutable,
    Derived,
}

/// Evidence for the current writer or its refusal paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Evidence {
    Synthetic(&'static str),
    Specimen,
}

/// A specific operation on this format. Read and write permissions are
/// independent, including for an operation that does both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Purpose(pub &'static str);

#[derive(Debug)]
pub struct Version {
    pub number: u32,
    pub read_by: &'static [Purpose],
    pub written_by: &'static [Purpose],
    pub evidence: &'static [Evidence],
}

#[derive(Debug)]
pub struct Format {
    pub id: &'static str,
    pub owner: &'static str,
    pub location: Location,
    pub locator: Locator,
    pub lifetime: Lifetime,
    pub versions: &'static [Version],
}

impl Format {
    pub fn reads(&self, purpose: Purpose) -> impl Iterator<Item = u32> {
        self.versions
            .iter()
            .filter(move |v| v.read_by.contains(&purpose))
            .map(|v| v.number)
    }

    pub fn writes(&self, purpose: Purpose) -> impl Iterator<Item = u32> {
        self.versions
            .iter()
            .filter(move |v| v.written_by.contains(&purpose))
            .map(|v| v.number)
    }
}

// Declare each number once. The named constants can be used in patterns,
// array lengths and other const contexts in the consuming crates. A u8
// locator keeps its width in owner code and widens only in the inventory.
macro_rules! formats {
    (@type) => { u32 };
    (@type u8) => { u8 };
    ($(
        $module:ident($id:literal, $owner:literal, $location:expr, $locator:expr, $lifetime:ident $(,)?) {
            $($name:ident $(: $width:ident)? = $number:expr =>
                [$($read:literal),* $(,)?], [$($write:literal),* $(,)?], [$($evidence:expr),+ $(,)?];
            )+
        }
    )+) => {
        $(
            pub mod $module {
                use crate::{Format, Lifetime, Purpose, Version};
                use crate::{Evidence::*, Location::*, Locator::*};

                $(pub const $name: formats!(@type $($width)?) = $number;)+

                pub static FORMAT: Format = Format {
                    id: $id,
                    owner: $owner,
                    location: $location,
                    locator: $locator,
                    lifetime: Lifetime::$lifetime,
                    versions: &[$(Version {
                        number: $name as u32,
                        read_by: &[$(Purpose($read)),*],
                        written_by: &[$(Purpose($write)),*],
                        evidence: &[$($evidence),+],
                    }),+],
                };
            }
        )+
        pub(crate) static ALL: &[&crate::Format] = &[$(&$module::FORMAT),+];
    };
}

mod gate;
pub use gate::{Access, FormatVersion, OutputVersion, Reason, Refusal};

pub mod catalog;
pub mod cli;
pub mod cluster;
pub mod engine;

/// Every production format, including issued artifacts and nested records.
pub fn all() -> impl Iterator<Item = &'static Format> {
    [catalog::ALL, cli::ALL, cluster::ALL, engine::ALL]
        .into_iter()
        .flatten()
        .copied()
}

/// A single row of the operator listing and the generated developer guide.
#[derive(Debug, PartialEq, Eq)]
pub struct Operation {
    pub id: &'static str,
    pub purpose: Purpose,
    pub reads: Vec<u32>,
    pub writes: Vec<u32>,
}

/// Sort by format and purpose. Versions follow the ascending registry order,
/// preserving gaps and operations that only read or only write.
pub fn operations() -> Vec<Operation> {
    let mut rows = Vec::new();
    for format in all() {
        let purposes: std::collections::BTreeSet<_> = format
            .versions
            .iter()
            .flat_map(|v| v.read_by.iter().chain(v.written_by))
            .copied()
            .collect();
        rows.extend(purposes.into_iter().map(|purpose| Operation {
            id: format.id,
            purpose,
            reads: format.reads(purpose).collect(),
            writes: format.writes(purpose).collect(),
        }));
    }
    rows.sort_unstable_by_key(|row| (row.id, row.purpose));
    rows
}
