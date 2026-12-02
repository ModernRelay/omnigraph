//! Native Lance ref names for graph branches.
//!
//! A graph branch's *logical* name is the identity every public surface, write
//! gate, policy scope, and `graph_head:<branch>` row uses. Its *native* Lance
//! ref carries an incarnation suffix: `{logical}.{ulid}`. Every create mints a
//! fresh incarnation, so a recreated branch never shares `tree/{ref}/` bytes
//! with a dead predecessor. A late-settling reclaim of the old ref can only
//! touch a path nothing references any more, which turns the
//! delete/recreate race into ordinary garbage for cleanup instead of silent
//! data loss. Refs without a suffix are legacy incarnations (native ==
//! logical) and keep resolving unchanged.
//!
//! Main's branch catalog registers live lifetimes. In older formats, the
//! manifest dataset's native refs are the branch registry.

use crate::error::{OmniError, Result};
use crate::graph_commit_id::{canonical_ulid, is_valid_graph_commit_id, parse_history_block_id};

/// Length of a Crockford-base32 ULID string.
pub const INCARNATION_LEN: usize = 26;

/// Mint a fresh branch incarnation.
pub fn mint_incarnation() -> String {
    crate::dst_ids::new_ulid().to_string()
}

/// The native Lance ref name for one incarnation of a logical branch.
pub fn native_branch_name(logical: &str, incarnation: &str) -> String {
    format!("{logical}.{incarnation}")
}

/// Names can conservatively retain unpublished forks, never authorize ownership.
/// Unknown generated names lack enough evidence to reclaim safely.
pub fn retain_unpublished_table_fork(
    native: &str,
    incarnation_is_live: impl FnOnce(&str) -> bool,
) -> bool {
    let Some(rest) = native.strip_prefix("fork.") else {
        return false;
    };
    let mut parts = rest.split('.');
    let (Some(incarnation), Some(base), Some(commit), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return true;
    };
    if !is_incarnation(incarnation)
        || !is_incarnation(commit)
        || !base.strip_prefix('m').is_some_and(|version| {
            version
                .parse::<u64>()
                .is_ok_and(|parsed| parsed.to_string() == version)
        })
    {
        return true;
    }
    incarnation_is_live(incarnation)
}

fn is_incarnation(candidate: &str) -> bool {
    candidate.len() == INCARNATION_LEN
        && candidate
            .parse::<ulid::Ulid>()
            .is_ok_and(|id| id.to_string() == candidate)
}

/// Split a native ref name into its logical name and incarnation.
///
/// Only the final path segment may carry the suffix. Names without a
/// well-formed suffix are legacy incarnations and split to `(name, None)`.
pub fn split_native_branch_name(native: &str) -> (&str, Option<&str>) {
    if let Some(dot) = native.rfind('.') {
        let (logical, incarnation) = (&native[..dot], &native[dot + 1..]);
        if is_incarnation(incarnation) && !logical.is_empty() && !logical.ends_with('/') {
            return (logical, Some(incarnation));
        }
    }
    (native, None)
}

/// The logical branch a native ref belongs to.
pub fn logical_branch_name(native: &str) -> &str {
    split_native_branch_name(native).0
}

/// Refuse a logical name with an incarnation-shaped suffix in any path
/// segment. A final segment could not be split back unambiguously, and an
/// inner one (`feature.<id>/child`) would place the child's tree under a
/// native ref's physical path, reintroducing the ancestor/descendant overlap
/// the suffix exists to remove.
pub fn ensure_logical_branch_name(logical: &str) -> Result<()> {
    if logical
        .split('/')
        .any(|segment| split_native_branch_name(segment).1.is_some())
    {
        return Err(OmniError::manifest(format!(
            "branch name '{logical}' contains an incarnation-shaped suffix; choose another name"
        )));
    }
    Ok(())
}

/// Refuse, by the name as written, a new logical branch name that no native
/// ref can carry. A create mints the native ref `{logical}.{ULID}`, and
/// Lance's `check_valid_branch` admits a ref only when every `/`-separated
/// segment is non-empty and holds letters, digits (of any script), `.`, `-`
/// and `_`, no segment equals `.`, and the ref holds no `..`; the suffix appends `.` to the last
/// segment, so a name ending in `.` would hold `..`. The rule is Lance's,
/// read through the suffix, and one stricter: a name ending in `/` is
/// refused although Lance admits `{name}.{ULID}`, because
/// [`split_native_branch_name`] cannot split that ref back to the name, so
/// the branch would list under its native ref and resolve by no name. Lance's
/// other checks cannot fire on a minted ref and so are not repeated here: it
/// always ends in the 26-character ULID, so it never ends in `.lock` and is
/// never `main`, and `\` is already refused as a character. Only a create
/// applies the rule: reads keep resolving every live name, legacy refs
/// (native == logical) included.
pub fn ensure_new_branch_name(logical: &str) -> Result<()> {
    ensure_logical_branch_name(logical)?;
    let refuse = |rule: String| {
        Err(OmniError::manifest(format!(
            "branch name '{logical}' {rule}"
        )))
    };
    if let Some(refused) = logical
        .chars()
        .find(|c| !(c.is_alphanumeric() || matches!(c, '.' | '-' | '_' | '/')))
    {
        return refuse(format!(
            "contains {refused:?}; only letters, digits, '.', '-', '_' and '/' are allowed"
        ));
    }
    if logical.split('/').any(str::is_empty) {
        return refuse("has an empty segment; '/' must separate non-empty segments".to_string());
    }
    if logical.split('/').any(|segment| segment == ".") {
        return refuse("contains a '.' segment".to_string());
    }
    if logical.contains("..") {
        return refuse("contains '..'".to_string());
    }
    if logical.ends_with('.') {
        return refuse("ends in '.'".to_string());
    }
    // Lance 15's private check_new_branch budgets the twice-encoded native
    // ref name. The dot and the ULID suffix are ASCII and need no encoding.
    use object_store::path::PathPart;
    const MAX_NATIVE_NAME_BYTES: usize = 211;
    let encoded = PathPart::from(logical);
    let native_bytes = PathPart::from(encoded.as_ref()).as_ref().len() + 1 + INCARNATION_LEN;
    if native_bytes > MAX_NATIVE_NAME_BYTES {
        return refuse(format!(
            "uses {native_bytes} bytes with its encoded native suffix; the limit is {MAX_NATIVE_NAME_BYTES}"
        ));
    }
    Ok(())
}

pub const MERGE_INPUT_PREFIX: &str = "__omnigraph_merge_input_v1_";

/// Ownership encoded before the tag's single create-if-absent publication.
/// The digest bounds name length even for deeply nested branch identifiers;
/// the actual graph head remains available for the collector's ancestry test.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeInputOwner {
    pub incarnation_digest: String,
    pub graph_head: Option<String>,
}

/// `n` for no head, `b` plus a canonical block id as it is (delimiter-safe
/// ASCII; hex would double it past local filename limits when the tag is
/// created), `s` plus the hex of any other head.
pub fn encode_head(head: Option<&str>) -> String {
    match head {
        None => "n".to_string(),
        Some(head) if parse_history_block_id(head).is_ok_and(|id| id.is_some()) => {
            format!("b{head}")
        }
        Some(head) => {
            let mut encoded = String::from("s");
            for byte in head.as_bytes() {
                use std::fmt::Write;
                write!(&mut encoded, "{byte:02x}").expect("writing to a String cannot fail");
            }
            encoded
        }
    }
}

/// The inverse of [`encode_head`]. The hex form is checked on its own terms,
/// not through the current encoder, so hex block ids persisted before the `b`
/// form stay valid ownership witnesses.
pub fn decode_head(encoded: &str) -> Option<Option<String>> {
    if encoded == "n" {
        return Some(None);
    }
    if let Some(head) = encoded.strip_prefix('b') {
        return parse_history_block_id(head)
            .ok()
            .flatten()
            .map(|_| Some(head.to_string()));
    }
    let encoded = encoded.strip_prefix('s')?;
    if encoded.is_empty()
        || encoded.len() % 2 != 0
        || !encoded
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let bytes = (0..encoded.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&encoded[index..index + 2], 16).ok())
        .collect::<Option<Vec<_>>>()?;
    let head = String::from_utf8(bytes).ok()?;
    if !is_valid_graph_commit_id(&head) {
        return None;
    }
    Some(Some(head))
}

pub fn merge_input_owner(name: &str) -> Result<Option<MergeInputOwner>> {
    let Some(encoded) = name.strip_prefix(MERGE_INPUT_PREFIX) else {
        return Ok(None);
    };
    let invalid = || OmniError::manifest_conflict("malformed merge input retention tag");
    let mut parts = encoded.split('_');
    let digest = parts.next().ok_or_else(invalid)?;
    let head = parts.next().and_then(decode_head).ok_or_else(invalid)?;
    let nonce = parts.next().ok_or_else(invalid)?;
    if parts.next().is_some()
        || digest.len() != 64
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || nonce
            .parse::<ulid::Ulid>()
            .ok()
            .is_none_or(|id| id.to_string() != nonce)
    {
        return Err(invalid());
    }
    Ok(Some(MergeInputOwner {
        incarnation_digest: digest.to_string(),
        graph_head: head,
    }))
}

/// Only valid engine-owned tags exempt logical retirement; arbitrary native
/// tags retain Lance's existing refusal semantics.
pub fn is_merge_input_tag(name: &str) -> bool {
    matches!(merge_input_owner(name), Ok(Some(_)))
}

/// The reserved prefix of an unpublished graph commit's tag (RFC
/// "Unpublished graph commits"); the rest is the full `hb1` id it names.
pub const UNPUBLISHED_TAG_PREFIX: &str = "unpublished_";

/// The graph commit id a reserved proposal tag names: `None` for a tag of
/// another kind, an error for a reserved name that is not a commit id.
pub fn unpublished_tag_commit_id(name: &str) -> Result<Option<String>> {
    let Some(id) = name.strip_prefix(UNPUBLISHED_TAG_PREFIX) else {
        return Ok(None);
    };
    if !is_valid_graph_commit_id(id) {
        return Err(OmniError::manifest_internal(format!(
            "native tag '{name}' carries the reserved unpublished-commit prefix and names no \
             graph commit id"
        )));
    }
    Ok(Some(id.to_string()))
}

/// A valid proposal tag exempts logical retirement the way a merge-input
/// tag does: the proposal expires with the incarnation it targets.
pub fn is_unpublished_tag(name: &str) -> bool {
    matches!(unpublished_tag_commit_id(name), Ok(Some(_)))
}

/// The reserved prefix of an unattached graph branch's tag (RFC "Unattached
/// graph branches"); the rest is `<root>_<commit id>`, two canonical ULIDs.
pub const UNATTACHED_TAG_PREFIX: &str = "unattached_";

/// The candidate tag of the unattached snapshot `graph_commit_id` under `root`.
pub fn unattached_tag_name(root: &str, graph_commit_id: &str) -> String {
    format!("{UNATTACHED_TAG_PREFIX}{root}_{graph_commit_id}")
}

/// The prefix every candidate tag under `root` carries: descendant discovery
/// lists tags by this name prefix without decoding them.
pub fn unattached_tag_root_prefix(root: &str) -> String {
    format!("{UNATTACHED_TAG_PREFIX}{root}_")
}

/// The `(root, graph commit id)` a reserved candidate tag names: `None` for a
/// tag of another kind, an error for a reserved name whose two parts are not
/// both canonical ULIDs.
pub fn unattached_tag_parts(name: &str) -> Result<Option<(String, String)>> {
    let Some(rest) = name.strip_prefix(UNATTACHED_TAG_PREFIX) else {
        return Ok(None);
    };
    let invalid = || {
        OmniError::manifest_internal(format!(
            "native tag '{name}' carries the reserved unattached-branch prefix and names no \
             root and graph commit id"
        ))
    };
    let (root, graph_commit_id) = rest.split_once('_').ok_or_else(invalid)?;
    if canonical_ulid(root).is_none() || canonical_ulid(graph_commit_id).is_none() {
        return Err(invalid());
    }
    Ok(Some((root.to_string(), graph_commit_id.to_string())))
}

/// A valid candidate tag exempts logical retirement the way a proposal tag
/// does: the snapshot expires with the incarnation it targets.
pub fn is_unattached_tag(name: &str) -> bool {
    matches!(unattached_tag_parts(name), Ok(Some(_)))
}

/// Resolve a logical branch to its single live native ref.
///
/// `Ok(None)` means no incarnation exists. More than one live incarnation is a
/// registry invariant violation and fails loudly rather than guessing.
pub fn resolve_native_branch<'a>(
    natives: impl IntoIterator<Item = &'a str>,
    logical: &str,
) -> Result<Option<String>> {
    let mut matches: Vec<&str> = natives
        .into_iter()
        .filter(|native| logical_branch_name(native) == logical)
        .collect();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(Some(matches[0].to_string())),
        _ => {
            matches.sort_unstable();
            Err(OmniError::manifest_conflict(format!(
                "branch '{logical}' has {} live native incarnations ({}); run cleanup before \
                 using it",
                matches.len(),
                matches.join(", ")
            )))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_merge_input_heads_preserve_legacy_tags_and_fit_local_filenames() {
        fn legacy_hex(head: &str) -> String {
            let mut encoded = String::from("s");
            for byte in head.as_bytes() {
                use std::fmt::Write;
                write!(&mut encoded, "{byte:02x}").unwrap();
            }
            encoded
        }

        let head = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let nonce = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let digest = "ab".repeat(32);
        let owner_of = |encoded: &str| {
            merge_input_owner(&format!("{MERGE_INPUT_PREFIX}{digest}_{encoded}_{nonce}"))
                .unwrap()
                .unwrap()
        };
        assert_eq!(encode_head(None), "n");
        assert_eq!(owner_of("n").graph_head, None);
        assert_eq!(encode_head(Some(head)), legacy_hex(head));
        assert_eq!(
            owner_of(&legacy_hex(head)).graph_head.as_deref(),
            Some(head)
        );
        for slot in [0, 9, 10, 15] {
            let block_head = format!("hb1.{head}.{slot}.{nonce}");
            let encoded = encode_head(Some(&block_head));
            assert_eq!(encoded, format!("b{block_head}"));
            for encoded in [&encoded, &legacy_hex(&block_head)] {
                assert_eq!(
                    owner_of(encoded).graph_head.as_deref(),
                    Some(block_head.as_str())
                );
            }
        }
        let last_slot = crate::graph_commit_id::HISTORY_BLOCK_SLOTS - 1;
        let slot_digits = last_slot.to_string().len();
        let longest_block_head = format!("hb1.{head}.{last_slot}.{nonce}");
        let tag = format!(
            "{MERGE_INPUT_PREFIX}{digest}_{}_{nonce}",
            encode_head(Some(&longest_block_head))
        );
        assert_eq!(tag.len(), 178 + slot_digits);
        let staged = format!("{tag}.json.tmp.{}#1", "0".repeat(32));
        assert_eq!(staged.len(), 222 + slot_digits);
        let longest_counter = format!("{tag}.json.tmp.{}#{}", "0".repeat(32), u64::MAX);
        assert_eq!(longest_counter.len(), 241 + slot_digits);
        assert!(
            longest_counter.len() <= 255,
            "the tag's real staging path (Lance's `.json.tmp.<uuid>` plus the local object \
             store's `#<counter>`) fits a local filename"
        );

        for malformed in [
            "b".to_string(),
            "bn".to_string(),
            format!("b{head}"),
            format!(
                "bhb1.{head}.{}.{nonce}",
                crate::graph_commit_id::HISTORY_BLOCK_SLOTS
            ),
            format!("bhb1.{head}.015.{nonce}"),
            format!("bhb1.{}.15.{nonce}", head.to_lowercase()),
            format!("bhb1.{head}.15.{nonce}/child"),
            format!("bhb1.{head}.15.{nonce}_extra"),
            legacy_hex(head).replacen("5a", "5A", 1),
            legacy_hex(&longest_block_head).replacen("5a", "5A", 1),
        ] {
            assert_eq!(
                decode_head(&malformed),
                None,
                "malformed, or noncanonical like uppercase hex of a valid head: {malformed}"
            );
            let tag = format!("{MERGE_INPUT_PREFIX}{digest}_{malformed}_{nonce}");
            assert!(merge_input_owner(&tag).is_err(), "{tag}");
            assert!(!is_merge_input_tag(&tag));
        }
    }

    #[test]
    fn unattached_tag_names_carry_a_root_and_a_graph_commit_id() {
        let root = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let child = "01BX5ZZKBKACTAV9WEVGEMMVRZ";
        let name = unattached_tag_name(root, child);
        assert_eq!(
            name,
            "unattached_01ARZ3NDEKTSV4RRFFQ69G5FAV_01BX5ZZKBKACTAV9WEVGEMMVRZ"
        );
        assert_eq!(
            unattached_tag_parts(&name).unwrap(),
            Some((root.to_string(), child.to_string()))
        );
        assert!(name.starts_with(&unattached_tag_root_prefix(root)));
        assert!(is_unattached_tag(&name));
        assert!(!is_unpublished_tag(&name));
        assert_eq!(unpublished_tag_commit_id(&name).unwrap(), None);
        assert_eq!(unattached_tag_parts("user_tag").unwrap(), None);
        assert_eq!(
            unattached_tag_parts(&format!("{UNPUBLISHED_TAG_PREFIX}{child}")).unwrap(),
            None
        );
        for malformed in [
            "unattached_".to_string(),
            format!("unattached_{root}"),
            format!("unattached_{root}_"),
            format!("unattached__{child}"),
            format!("unattached_{root}_{child}_extra"),
            format!("unattached_{root}_hb1.{root}.3.{child}"),
            format!("unattached_{}_{child}", root.to_lowercase()),
            format!("unattached_{root}_{child}/child"),
        ] {
            assert!(unattached_tag_parts(&malformed).is_err(), "{malformed}");
            assert!(!is_unattached_tag(&malformed), "{malformed}");
        }
    }

    #[test]
    fn unpublished_fork_retention_tracks_incarnations_not_logical_names() {
        let incarnation = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let replacement = "01BX5ZZKBKACTAV9WEVGEMMVRZ";
        let native = "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m42.01ARZ3NDEKTSV4RRFFQ69G5FAW";
        assert!(retain_unpublished_table_fork(native, |owner| owner == incarnation));
        assert!(!retain_unpublished_table_fork(native, |owner| owner == replacement));
        assert!(!retain_unpublished_table_fork(native, |_| false));
    }

    #[test]
    fn unknown_generated_forks_are_retained_without_authorizing_identity() {
        for native in [
            "fork.legacy.m42.01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "fork.future-format",
            "fork.ZZZZZZZZZZZZZZZZZZZZZZZZZZ.m42.01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m42.ZZZZZZZZZZZZZZZZZZZZZZZZZZ",
            "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m042.01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m18446744073709551616.01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.mbad.01ARZ3NDEKTSV4RRFFQ69G5FAW",
            "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m42.bad",
            "fork.01ARZ3NDEKTSV4RRFFQ69G5FAV.m42.01ARZ3NDEKTSV4RRFFQ69G5FAW/child",
        ] {
            assert!(retain_unpublished_table_fork(native, |_| {
                panic!("unknown names cannot identify an owner")
            }));
        }
        assert!(!retain_unpublished_table_fork("feature", |_| true));
    }

    #[test]
    fn minted_native_names_split_back_to_their_logical_name() {
        let incarnation = mint_incarnation();
        assert_eq!(incarnation.len(), INCARNATION_LEN);
        let native = native_branch_name("feature/x", &incarnation);
        assert_eq!(
            split_native_branch_name(&native),
            ("feature/x", Some(incarnation.as_str()))
        );
        assert_eq!(logical_branch_name(&native), "feature/x");
    }

    #[test]
    fn legacy_and_lookalike_names_are_not_split() {
        assert_eq!(split_native_branch_name("feature"), ("feature", None));
        assert_eq!(split_native_branch_name("v1.2.3"), ("v1.2.3", None));
        assert_eq!(
            split_native_branch_name("x.ZZZZZZZZZZZZZZZZZZZZZZZZZZ"),
            ("x.ZZZZZZZZZZZZZZZZZZZZZZZZZZ", None)
        );
        // Wrong length, wrong alphabet (I/L/O/U, lowercase), or a leading dot.
        assert_eq!(
            split_native_branch_name("x.01ARZ3NDEKTSV4RRFFQ69G5FA"),
            ("x.01ARZ3NDEKTSV4RRFFQ69G5FA", None)
        );
        assert_eq!(
            split_native_branch_name("x.01ARZ3NDEKTSV4RRFFQ69G5FAI"),
            ("x.01ARZ3NDEKTSV4RRFFQ69G5FAI", None)
        );
        assert_eq!(
            split_native_branch_name("x.01arz3ndektsv4rrffq69g5fav"),
            ("x.01arz3ndektsv4rrffq69g5fav", None)
        );
        assert_eq!(
            split_native_branch_name(".01ARZ3NDEKTSV4RRFFQ69G5FAV"),
            (".01ARZ3NDEKTSV4RRFFQ69G5FAV", None)
        );
    }

    #[test]
    fn logical_names_that_look_suffixed_are_refused() {
        ensure_logical_branch_name("feature").unwrap();
        ensure_logical_branch_name("release.1.2").unwrap();
        let err = ensure_logical_branch_name("feature.01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap_err();
        assert!(err.to_string().contains("incarnation-shaped"), "{err}");
    }

    /// The create rule is Lance's ref rule read through the incarnation
    /// suffix: over every short name from an alphabet of legal and refused
    /// characters, a name passes exactly when Lance admits its native ref and
    /// that ref splits back to the name. Only a trailing `/` separates the two.
    #[test]
    fn new_branch_names_pass_exactly_when_lance_admits_their_native_ref() {
        let alphabet = ['a', 'é', '1', '.', '-', '_', '/', ' ', '~', '\\', '^'];
        let mut names = vec![String::new()];
        let mut frontier = vec![String::new()];
        for _ in 0..4 {
            frontier = frontier
                .iter()
                .flat_map(|prefix| alphabet.iter().map(move |c| format!("{prefix}{c}")))
                .collect();
            names.extend(frontier.iter().cloned());
        }
        let incarnation = mint_incarnation();
        for name in names.iter().skip(1) {
            let native = native_branch_name(name, &incarnation);
            let lance = lance::dataset::refs::check_valid_branch(&native);
            let splits_back = split_native_branch_name(&native).0 == name;
            assert_eq!(splits_back, !name.ends_with('/'), "'{name}'");
            let ours = ensure_new_branch_name(name);
            assert_eq!(
                ours.is_ok(),
                lance.is_ok() && splits_back,
                "'{name}': ours {ours:?}, Lance {lance:?}"
            );
            if let Err(error) = ours {
                assert!(
                    error
                        .to_string()
                        .contains(&format!("branch name '{name}' ")),
                    "{error}"
                );
            }
        }
        ensure_new_branch_name("a".repeat(184).as_str()).unwrap();
        assert!(ensure_new_branch_name("a".repeat(185).as_str()).is_err());
        let nested = "a/".repeat(35) + "leaf";
        for name in [nested, "é".repeat(24)] {
            let native = native_branch_name(&name, &incarnation);
            let encoded = object_store::path::PathPart::from(native.as_str());
            let bytes = object_store::path::PathPart::from(encoded.as_ref())
                .as_ref()
                .len();
            assert!(bytes > 211);
            assert!(ensure_new_branch_name(&name).is_err());
        }
        ensure_new_branch_name("é/ü").unwrap();
        ensure_new_branch_name("release.1.2").unwrap();
        let err = ensure_new_branch_name("feature.01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap_err();
        assert!(err.to_string().contains("incarnation-shaped"), "{err}");
    }

    #[test]
    fn resolution_returns_the_single_live_incarnation_or_fails_loudly() {
        let a = native_branch_name("feature", "01ARZ3NDEKTSV4RRFFQ69G5FAV");
        let b = native_branch_name("feature", "01BX5ZZKBKACTAV9WEVGEMMVRZ");
        let other = native_branch_name("other", "01ARZ3NDEKTSV4RRFFQ69G5FAV");
        let natives = [a.as_str(), other.as_str(), "legacy"];
        assert_eq!(
            resolve_native_branch(natives, "feature")
                .unwrap()
                .as_deref(),
            Some(a.as_str())
        );
        assert_eq!(
            resolve_native_branch(natives, "legacy").unwrap().as_deref(),
            Some("legacy")
        );
        assert_eq!(resolve_native_branch(natives, "missing").unwrap(), None);
        let err = resolve_native_branch([a.as_str(), b.as_str()], "feature").unwrap_err();
        assert!(
            err.to_string().contains("2 live native incarnations"),
            "{err}"
        );
    }
}
