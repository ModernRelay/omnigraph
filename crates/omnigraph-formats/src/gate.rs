//! A decision concerns a single operation on one captured version. It says
//! nothing about payload integrity, content, authority or permitted transitions.

use std::fmt;

use crate::{Format, Purpose};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    Older,
    Newer,
    Gap,
    WrongPurpose,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Read,
    Write,
}

#[derive(Debug)]
pub struct Refusal {
    pub format: &'static Format,
    pub purpose: Purpose,
    pub found: u32,
    pub access: Access,
    pub reason: Reason,
}

impl Refusal {
    pub fn supported(&self) -> impl Iterator<Item = u32> + '_ {
        self.format.versions.iter().filter_map(|v| {
            let uses = match self.access {
                Access::Read => v.read_by,
                Access::Write => v.written_by,
            };
            uses.contains(&self.purpose).then_some(v.number)
        })
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let verb = match self.access {
            Access::Read => "reads",
            Access::Write => "writes",
        };
        write!(
            f,
            "{} version {} is unsupported for {}. This operation {verb} ",
            self.format.id, self.found, self.purpose.0
        )?;
        let mut versions = self.supported();
        let Some(first) = versions.next() else {
            return f.write_str("no versions");
        };
        write!(f, "{first}")?;
        for n in versions {
            write!(f, ", {n}")?;
        }
        Ok(())
    }
}

impl std::error::Error for Refusal {}

/// The input version admitted for one use. Only the registry issues it.
#[derive(Clone, Copy, Debug)]
pub struct FormatVersion {
    format: &'static Format,
    purpose: Purpose,
    number: u32,
}

impl FormatVersion {
    pub fn format(self) -> &'static Format {
        self.format
    }
    pub fn purpose(self) -> Purpose {
        self.purpose
    }
    pub fn number(self) -> u32 {
        self.number
    }
}

/// A writer's selection is independent of any input version.
#[derive(Clone, Copy, Debug)]
pub struct OutputVersion {
    format: &'static Format,
    purpose: Purpose,
    number: u32,
}

impl OutputVersion {
    pub fn format(self) -> &'static Format {
        self.format
    }
    pub fn purpose(self) -> Purpose {
        self.purpose
    }
    pub fn number(self) -> u32 {
        self.number
    }
}

impl Format {
    pub fn admit(&'static self, purpose: Purpose, found: u32) -> Result<FormatVersion, Refusal> {
        if self.reads(purpose).any(|v| v == found) {
            Ok(FormatVersion {
                format: self,
                purpose,
                number: found,
            })
        } else {
            Err(self.refuse(purpose, found, Access::Read))
        }
    }

    pub fn select(&'static self, purpose: Purpose, number: u32) -> Result<OutputVersion, Refusal> {
        if self.writes(purpose).any(|v| v == number) {
            Ok(OutputVersion {
                format: self,
                purpose,
                number,
            })
        } else {
            Err(self.refuse(purpose, number, Access::Write))
        }
    }

    fn refuse(&'static self, purpose: Purpose, found: u32, access: Access) -> Refusal {
        let reason = if self.versions.iter().any(|v| v.number == found) {
            Reason::WrongPurpose
        } else if self.versions.iter().all(|v| v.number < found) {
            Reason::Newer
        } else if self.versions.iter().all(|v| v.number > found) {
            Reason::Older
        } else {
            Reason::Gap
        };
        Refusal {
            format: self,
            purpose,
            found,
            access,
            reason,
        }
    }
}
