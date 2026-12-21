//! The one identity of a local storage root.
//!
//! A local root has three spellings that must name the same directory: the
//! `Path` the OS opens, the string Lance and the storage adapters receive as a
//! location, and the `file://` URI a cluster records. Parsing any of them back
//! by hand went wrong in three ways: a Windows `\\?\C:\…` prefix was kept (its
//! `?` starts a URL query), a `?` in a directory name was cut off as a query,
//! and a URI was built by concatenation and read back as text. [`LocalRoot`]
//! holds all three, and the only way to make one is [`LocalRoot::parse`] (or
//! [`LocalRoot::join`], which checks its child by the same rule), so a root
//! that Lance cannot address, or that a `file://` URI cannot name, is not a
//! value. This is the local counterpart of `s3_root_key`.
//!
//! The refusal rule is one, and a property of the root:
//!
//! * A location holding `?` is refused. Lance cuts a dataset location at its
//!   first `?` and reads the rest as a URL query (`BranchLocation::join_str`),
//!   so a branch of such a graph is written outside its root.
//! * A path that is not UTF-8 is refused: the storage string would name
//!   another directory.
//! * On Windows, a path that only the verbatim `\\?\` form can name (over 260
//!   characters, a reserved device name, a name ending in a dot or a space) is
//!   refused: no plain spelling exists, and the verbatim one holds `?`.
//!
//! `#`, `%`, spaces, non-ASCII and the other characters Lance's URL path
//! encoding escapes are accepted, because every file of the graph stays under
//! the root and a copy of the root reads back. Lance (the pinned release)
//! does open an empty directory at the percent-encoded spelling beside the
//! root for them; the `local_root_*` engine tests pin that no *file* lands
//! there. The cluster's `file://` URI is percent-encoded by `url`, so `#` and
//! `%` round-trip through it.

#[cfg(windows)]
use std::path::Component;
use std::path::{Path, PathBuf};

use url::Url;

use crate::{
    FILE_SCHEME_PREFIX, Result, StorageError, StorageFailureKind, absolutize_lexically,
    redacted_storage_uri,
};

/// A local directory a graph or cluster lives under, in the three spellings
/// the layers need, derived once from one resolved path.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LocalRoot {
    path: PathBuf,
    storage: String,
    file_uri: String,
}

impl LocalRoot {
    /// A root from a bare path or a `file://` URI: made absolute, with the
    /// deepest existing ancestor resolved so aliases (symlinks, and on Windows
    /// the verbatim `\\?\` form `canonicalize` answers with) converge, and the
    /// rest of the name appended unchanged, which makes it safe to compute
    /// before `init` creates the directory. Nothing is read or written below
    /// the deepest existing ancestor.
    pub fn parse(input: &str) -> Result<Self> {
        Self::build(Self::decode(input)?, true)
    }

    /// [`Self::parse`] for a path already in hand.
    pub fn from_path(path: &Path) -> Result<Self> {
        Self::build(path.to_path_buf(), true)
    }

    /// [`Self::parse`] without resolving aliases: the spelling a caller wrote,
    /// made absolute. For joining a child onto a root that is already resolved.
    pub fn parse_as_written(input: &str) -> Result<Self> {
        Self::build(Self::decode(input)?, false)
    }

    /// The root `relative` below this one, checked by the same rule.
    pub fn join(&self, relative: &str) -> Result<Self> {
        Self::build(self.path.join(relative.trim_start_matches('/')), false)
    }

    /// The path the OS opens, in the platform's own spelling.
    pub fn as_path(&self) -> &Path {
        &self.path
    }

    /// The location Lance and the storage adapters receive. On Windows its
    /// separators are `/` and it has no verbatim prefix: Windows reads `/` as a
    /// separator, and a verbatim path would read it as part of a name.
    pub fn as_storage_str(&self) -> &str {
        &self.storage
    }

    /// The `file://` URI of this root, as `url` spells it (percent-encoded,
    /// `file:///C:/…` for a drive, `file://server/share/…` for a share).
    /// [`Self::parse`] reads it back to this root.
    pub fn to_file_uri(&self) -> String {
        self.file_uri.clone()
    }

    fn decode(input: &str) -> Result<PathBuf> {
        if !input.starts_with(FILE_SCHEME_PREFIX) {
            return Ok(PathBuf::from(input));
        }
        let url = Url::parse(input).map_err(|err| {
            refusal(
                input,
                format!("is not a file URI ({err}); write the directory as a path"),
            )
        })?;
        // A path holds no query or fragment; `to_file_path` would drop one and
        // name another directory than the one written.
        if url.query().is_some() || url.fragment().is_some() {
            return Err(refusal(
                input,
                "has a query or a fragment, which no local path holds; percent-encode a ? or # \
                 that belongs to a directory name, or move the directory to a path without ?",
            ));
        }
        url.to_file_path()
            .map_err(|_| refusal(input, "names no local path"))
    }

    fn build(path: PathBuf, resolve_aliases: bool) -> Result<Self> {
        let shown = path.display().to_string();
        let absolute = absolutize_lexically(path)?;
        // A `?` the caller wrote is refused before any resolution: on Windows
        // resolving answers the verbatim form, and a name holding `?` has no
        // plain spelling, which would hide the reason.
        if absolute
            .to_str()
            .is_some_and(|text| text.trim_start_matches(r"\\?\").contains('?'))
        {
            return Err(question_mark_refusal(&shown));
        }
        let resolved = if resolve_aliases {
            resolve_deepest_ancestor(absolute)
        } else {
            absolute
        };
        let plain = plain_path(&resolved).ok_or_else(|| {
            refusal(
                &shown,
                "has no plain Windows path: it is longer than 260 characters or holds a name \
                 Windows reserves (such as CON, or one ending in a dot or a space); move it to \
                 a shorter path without ?",
            )
        })?;
        let storage = spell(&plain).ok_or_else(|| {
            refusal(
                &shown,
                "is not valid UTF-8, so no storage location names it",
            )
        })?;
        if storage.contains('?') {
            return Err(question_mark_refusal(&storage));
        }
        let file_uri = Url::from_file_path(&plain)
            .map_err(|()| refusal(&storage, "has no file URI"))?
            .to_string();
        Ok(Self {
            path: plain,
            storage,
            file_uri,
        })
    }
}

fn question_mark_refusal(root: &str) -> StorageError {
    refusal(
        root,
        "holds '?', which a storage location reads as the start of a URL query, so a branch \
         would be written outside the root; move it to a path without ?",
    )
}

fn refusal(root: &str, reason: impl AsRef<str>) -> StorageError {
    StorageError::backend(
        StorageFailureKind::Configuration,
        format!(
            "local storage root '{}' {}",
            redacted_storage_uri(root),
            reason.as_ref()
        ),
    )
}

/// `absolute` with its deepest existing ancestor canonicalized and the
/// missing suffix appended unchanged. A path with no resolvable ancestor keeps
/// its lexical spelling.
fn resolve_deepest_ancestor(absolute: PathBuf) -> PathBuf {
    let mut ancestor = absolute.as_path();
    let mut suffix = Vec::new();
    loop {
        if let Ok(canonical) = std::fs::canonicalize(ancestor) {
            let mut resolved = canonical;
            for component in suffix.iter().rev() {
                resolved.push(component);
            }
            return resolved;
        }
        let Some(name) = ancestor.file_name() else {
            return absolute;
        };
        suffix.push(name.to_os_string());
        let Some(parent) = ancestor.parent() else {
            return absolute;
        };
        ancestor = parent;
    }
}

/// The storage spelling of `path`: UTF-8, no trailing separator except on a
/// filesystem root (`/`, `C:/`), and on Windows `/` between components.
pub(crate) fn spell(path: &Path) -> Option<String> {
    let text = path.to_str()?;
    #[cfg(windows)]
    let text = text.replace('\\', "/");
    #[cfg(not(windows))]
    let text = text.to_owned();
    if path.parent().is_none() {
        return Some(text);
    }
    let trimmed = text.trim_end_matches('/');
    Some(if trimmed.is_empty() {
        text
    } else {
        trimmed.to_owned()
    })
}

#[cfg(not(windows))]
fn plain_path(path: &Path) -> Option<PathBuf> {
    Some(path.to_path_buf())
}

/// `path` without its verbatim prefix wherever the plain path names the same
/// file, else `None`: a verbatim spelling is no storage location, because its
/// `?` is a URL query to Lance and `/` is part of a name in it.
///
/// The rule is that of the `dunce` crate (`simplified`), which drops the prefix
/// from a drive path only, extended to a share (`\\?\UNC\server\share\…`) and
/// to the device names `dunce` leaves out. Every name must be one Windows
/// accepts outside the verbatim form: not empty, not a reserved device name
/// (`CON`, `com1.txt`, `CONIN$`, `COM¹`, …), not ending in a dot or a space,
/// none of `<>:"/\|?*` or a control character, at most 255 UTF-16 units; no
/// component may be `.` or `..`; and the whole path must fit `MAX_PATH`, 260
/// UTF-16 units. Reserved names: Microsoft, "Naming Files, Paths, and
/// Namespaces".
#[cfg(windows)]
fn plain_path(path: &Path) -> Option<PathBuf> {
    use std::path::Prefix;
    let mut components = path.components();
    let Some(Component::Prefix(prefix)) = components.next() else {
        return Some(path.to_path_buf());
    };
    if !prefix.kind().is_verbatim() {
        return Some(path.to_path_buf());
    }
    let text = path.to_str()?;
    let plain = match prefix.kind() {
        // `\\?\C:\…` -> `C:\…`
        Prefix::VerbatimDisk(_) => text.get(4..)?.to_owned(),
        // `\\?\UNC\server\share\…` -> `\\server\share\…`
        Prefix::VerbatimUNC(server, share)
            if plain_windows_name(server) && plain_windows_name(share) =>
        {
            format!(r"\{}", text.get(7..)?)
        }
        _ => return None,
    };
    let plain_names = components.all(|component| match component {
        Component::RootDir => true,
        Component::Normal(name) => plain_windows_name(name),
        _ => false,
    });
    (plain_names && text.encode_utf16().count() <= 260).then(|| PathBuf::from(plain))
}

#[cfg(windows)]
fn plain_windows_name(name: &std::ffi::OsStr) -> bool {
    const RESERVED: [&str; 28] = [
        "AUX",
        "NUL",
        "PRN",
        "CON",
        "CONIN$",
        "CONOUT$",
        "COM1",
        "COM2",
        "COM3",
        "COM4",
        "COM5",
        "COM6",
        "COM7",
        "COM8",
        "COM9",
        "COM\u{b9}",
        "COM\u{b2}",
        "COM\u{b3}",
        "LPT1",
        "LPT2",
        "LPT3",
        "LPT4",
        "LPT5",
        "LPT6",
        "LPT7",
        "LPT8",
        "LPT9",
        "LPT\u{b9}",
    ];
    const RESERVED_MORE: [&str; 2] = ["LPT\u{b2}", "LPT\u{b3}"];
    let Some(name) = name.to_str() else {
        return false;
    };
    // `con.txt` and `con .` are the device too.
    let stem = name
        .split('.')
        .next()
        .unwrap_or(name)
        .trim_end_matches([' ', '.']);
    !name.is_empty()
        && name.encode_utf16().count() <= 255
        && !name.ends_with(['.', ' '])
        && !name.bytes().any(|byte| {
            matches!(
                byte,
                0..=31 | b'<' | b'>' | b':' | b'"' | b'/' | b'\\' | b'|' | b'?' | b'*'
            )
        })
        && !RESERVED
            .iter()
            .chain(RESERVED_MORE.iter())
            .any(|reserved| stem.eq_ignore_ascii_case(reserved))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One name per hazard: what a URI, a URL path encoder or Lance reads as
    /// something other than a directory name.
    const NAMES: [&str; 14] = [
        "plain",
        "with space",
        "Jane Doe",
        "h#x",
        "p%x",
        "p%25x",
        "p%3Fx",
        "\u{e9}t\u{e9}",
        "\u{65e5}\u{672c}",
        "a+b&c=d",
        "br[ack]ets",
        "a^b`c{d}e|f~g",
        "quote'single",
        "semi;colon,comma",
    ];

    /// A root of every name round-trips parse -> storage string -> file URI ->
    /// parse, and each spelling parses back to the same root.
    #[test]
    fn every_spelling_of_a_root_parses_back_to_it() {
        let parent = tempfile::tempdir().unwrap();
        for name in NAMES {
            // Windows refuses these characters in a name.
            if cfg!(windows) && name.contains(['|', '<', '>', '"', '*', ':']) {
                continue;
            }
            let dir = parent.path().join(name);
            std::fs::create_dir(&dir).unwrap();
            let root = LocalRoot::parse(dir.to_str().unwrap()).unwrap();
            for spelling in [
                root.as_storage_str().to_owned(),
                root.to_file_uri(),
                dir.to_str().unwrap().to_owned(),
                format!("{}/", root.as_storage_str()),
            ] {
                assert_eq!(
                    LocalRoot::parse(&spelling).unwrap(),
                    root,
                    "{name}: {spelling}"
                );
            }
            assert_eq!(
                std::fs::canonicalize(root.as_path()).unwrap(),
                std::fs::canonicalize(&dir).unwrap(),
                "{name}"
            );
            assert!(root.to_file_uri().starts_with("file://"), "{name}");
            let child = root.join("nodes/person/tree/feature").unwrap();
            assert_eq!(
                LocalRoot::parse(child.as_storage_str()).unwrap(),
                child,
                "{name}"
            );
            assert_eq!(
                child.as_path(),
                root.as_path().join("nodes/person/tree/feature"),
                "{name}"
            );
        }
    }

    /// A root not yet created resolves the same way: its existing ancestor is
    /// resolved and the missing suffix kept.
    #[test]
    fn a_root_not_yet_created_keeps_its_missing_suffix() {
        let parent = tempfile::tempdir().unwrap();
        let root =
            LocalRoot::parse(parent.path().join("new dir/g.omni").to_str().unwrap()).unwrap();
        assert!(root.as_storage_str().ends_with("/new dir/g.omni"));
        assert_eq!(LocalRoot::parse(&root.to_file_uri()).unwrap(), root);
    }

    /// The one refusal: a `?` anywhere in the spelled root, however it was
    /// written, and a file URI that holds a query or a fragment.
    #[test]
    fn a_root_holding_a_question_mark_is_never_a_value() {
        let data = if cfg!(windows) { "C:/data" } else { "/data" };
        let uri = |path: &str| format!("file:///{}/{path}", data.trim_start_matches('/'));
        for refused in [
            format!("{data}/q?x/graph"),
            format!("{data}/graph?"),
            uri("q%3Fx/graph"),
            uri("q%3fx/graph"),
            uri("q?x/graph"),
            uri("h#x/graph"),
        ] {
            let error = LocalRoot::parse(&refused).unwrap_err().to_string();
            assert!(
                error.contains("holds '?'") || error.contains("query or a fragment"),
                "{refused}: {error}"
            );
        }
        let parent = tempfile::tempdir().unwrap();
        let root = LocalRoot::parse(parent.path().to_str().unwrap()).unwrap();
        assert!(root.join("a/b?c").is_err());
        assert!(
            root.join("a/b%3Fc").is_ok(),
            "a literal percent sign is a name"
        );
    }

    /// `%XX` in a file URI is decoded once: `p%2525x` names the directory
    /// `p%25x`, and the URI of `p%25x` encodes the percent sign.
    #[test]
    fn a_file_uri_is_percent_decoded_exactly_once() {
        let parent = tempfile::tempdir().unwrap();
        let dir = parent.path().join("p%25x");
        std::fs::create_dir(&dir).unwrap();
        let root = LocalRoot::parse(dir.to_str().unwrap()).unwrap();
        assert!(
            root.to_file_uri().ends_with("/p%2525x"),
            "{}",
            root.to_file_uri()
        );
        assert!(root.as_storage_str().ends_with("/p%25x"));
    }

    /// A path with no `Path` spelling in UTF-8 is refused, not lossily renamed.
    #[cfg(unix)]
    #[test]
    fn a_path_that_is_not_utf8_is_refused() {
        use std::os::unix::ffi::OsStrExt;
        let path = Path::new(std::ffi::OsStr::from_bytes(b"/data/caf\xe9"));
        let error = LocalRoot::from_path(path).unwrap_err().to_string();
        assert!(error.contains("not valid UTF-8"), "{error}");
    }

    #[cfg(unix)]
    #[test]
    fn a_unix_root_spells_as_its_path_and_a_filesystem_root_keeps_its_slash() {
        let root = LocalRoot::parse("/").unwrap();
        assert_eq!(root.as_storage_str(), "/");
        assert_eq!(root.to_file_uri(), "file:///");
        let root = LocalRoot::parse("file:///data//graph.omni/").unwrap();
        assert_eq!(root.as_storage_str(), "/data/graph.omni");
        assert_eq!(root.to_file_uri(), "file:///data/graph.omni");
    }

    #[cfg(windows)]
    #[test]
    fn windows_spellings_name_one_root() {
        for (input, storage, uri) in [
            (
                r"C:\Jane Doe\graph",
                "C:/Jane Doe/graph",
                "file:///C:/Jane%20Doe/graph",
            ),
            (
                r"C:\Jane Doe\graph\",
                "C:/Jane Doe/graph",
                "file:///C:/Jane%20Doe/graph",
            ),
            (
                r"C:/Jane Doe/graph",
                "C:/Jane Doe/graph",
                "file:///C:/Jane%20Doe/graph",
            ),
            (
                r"\\?\C:\Jane Doe\graph",
                "C:/Jane Doe/graph",
                "file:///C:/Jane%20Doe/graph",
            ),
            (
                "file:///C:/Jane%20Doe/graph/",
                "C:/Jane Doe/graph",
                "file:///C:/Jane%20Doe/graph",
            ),
            (
                "file://C:/Jane Doe/graph",
                "C:/Jane Doe/graph",
                "file:///C:/Jane%20Doe/graph",
            ),
            (r"C:\h#x\p%x", "C:/h#x/p%x", "file:///C:/h%23x/p%25x"),
            (
                "C:\\\u{e9}t\u{e9}",
                "C:/\u{e9}t\u{e9}",
                "file:///C:/%C3%A9t%C3%A9",
            ),
            (
                r"\\server\share\Jane Doe",
                "//server/share/Jane Doe",
                "file://server/share/Jane%20Doe",
            ),
            (
                r"\\?\UNC\server\share\Jane Doe",
                "//server/share/Jane Doe",
                "file://server/share/Jane%20Doe",
            ),
            (
                "file://server/share/Jane%20Doe",
                "//server/share/Jane Doe",
                "file://server/share/Jane%20Doe",
            ),
            (r"C:\", "C:/", "file:///C:/"),
            (r"\\?\C:\", "C:/", "file:///C:/"),
        ] {
            // These directories are not created: only the drive can resolve.
            let root = LocalRoot::parse_as_written(input).unwrap();
            assert_eq!(root.as_storage_str(), storage, "{input}");
            assert_eq!(root.to_file_uri(), uri, "{input}");
            assert_eq!(
                LocalRoot::parse_as_written(&root.to_file_uri()).unwrap(),
                root,
                "{input}"
            );
            assert_eq!(
                LocalRoot::parse_as_written(root.as_storage_str()).unwrap(),
                root,
                "{input}"
            );
        }
    }

    /// Only the verbatim form names these, so no root holds them.
    #[cfg(windows)]
    #[test]
    fn a_windows_path_with_no_plain_spelling_is_refused() {
        let long = format!(r"\\?\C:\{}\{}", "a".repeat(150), "b".repeat(150));
        for verbatim in [
            r"\\?\C:\Jane Doe\CON",
            r"\\?\C:\Jane Doe\con.txt",
            r"\\?\C:\Jane Doe\CONIN$",
            r"\\?\C:\Jane Doe\CONOUT$",
            "\\\\?\\C:\\Jane Doe\\COM\u{b9}",
            "\\\\?\\C:\\Jane Doe\\LPT\u{b3}.log",
            r"\\?\C:\Jane Doe\graph.",
            r"\\?\C:\Jane Doe\graph ",
            r"\\?\Volume{0b1c2d3e-0000-0000-0000-100000000000}\graph",
            r"\\?\UNC\server\CON\graph",
            long.as_str(),
        ] {
            let error = LocalRoot::parse_as_written(verbatim)
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("has no plain Windows path"),
                "{verbatim}: {error}"
            );
        }
    }

    /// Resolving through the real filesystem answers the verbatim form on
    /// Windows; the root is still the plain one.
    #[cfg(windows)]
    #[test]
    fn a_resolved_windows_root_has_no_verbatim_prefix() {
        let parent = tempfile::tempdir().unwrap();
        let root = LocalRoot::parse(parent.path().join("Jane Doe").to_str().unwrap()).unwrap();
        assert!(
            !root.as_storage_str().starts_with("//?/"),
            "{}",
            root.as_storage_str()
        );
        assert!(!root.as_path().to_str().unwrap().starts_with(r"\\?\"));
        assert_eq!(LocalRoot::parse(&root.to_file_uri()).unwrap(), root);
    }
}
