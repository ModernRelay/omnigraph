//! The executable a supervisor starts as its child.

use std::path::{Path, PathBuf};
use std::process::Command;

/// A program on disk that a supervisor starts and then passes its own
/// arguments. Outside tests it is a path and nothing else.
#[derive(Debug, Clone)]
pub(crate) struct Executable {
    path: PathBuf,
    #[cfg(test)]
    leading_arguments: Vec<std::ffi::OsString>,
}

impl Executable {
    pub(crate) fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            #[cfg(test)]
            leading_arguments: Vec::new(),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// The command that starts it, before the supervisor's own arguments.
    #[cfg(not(test))]
    pub(crate) fn command(&self) -> Command {
        Command::new(&self.path)
    }

    #[cfg(test)]
    pub(crate) fn command(&self) -> Command {
        let mut command = Command::new(&self.path);
        command.args(&self.leading_arguments);
        command
    }
}

#[cfg(test)]
impl From<PathBuf> for Executable {
    fn from(path: PathBuf) -> Self {
        Self::at(path)
    }
}

#[cfg(all(test, unix))]
impl Executable {
    /// A stand-in that writes no file: the system shell runs `body` with `$0`
    /// as `name` and the supervisor's arguments as `$1` onward.
    pub(crate) fn shell(body: &str, name: &Path) -> Self {
        Self {
            path: std::fs::canonicalize("/bin/sh").expect("the system shell resolves"),
            leading_arguments: vec!["-c".into(), body.into(), name.into()],
        }
    }

    /// The name a stand-in runs under, which its sidecar files extend.
    pub(crate) fn name(&self) -> &Path {
        self.leading_arguments
            .get(2)
            .map_or(self.path.as_path(), Path::new)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn a_shell_stand_in_runs_its_body_under_its_name_with_the_arguments_after_it() {
        let name = Path::new("/nowhere/stand-in");
        let stand_in = Executable::shell("printf '%s %s' \"$0\" \"$1\"", name);

        let output = stand_in.command().arg("first").output().unwrap();

        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            "/nowhere/stand-in first"
        );
        assert_eq!(stand_in.name(), name);
    }

    #[test]
    fn an_executable_on_disk_starts_with_no_argument_of_its_own() {
        let on_disk = Executable::at("/bin/echo");

        assert_eq!(on_disk.command().get_args().count(), 0);
        assert_eq!(on_disk.path(), Path::new("/bin/echo"));
        assert_eq!(on_disk.name(), Path::new("/bin/echo"));
    }
}
