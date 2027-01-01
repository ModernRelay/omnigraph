//! Persisted adjacency artifact: the in-memory CSR/CSC graph index serialized
//! to the object store, so a cold process loads topology with one GET instead
//! of scanning every edge table.
//!
//! Ownership contract: **only `optimize` writes the artifact; the query path
//! only loads.** Reads stay read-only toward the store, and a store that has
//! never been optimized simply misses and builds in memory as before.
//!
//! Format (binary; chosen over a JSON+base64 encoding by measurement at 100M
//! edges — decode+verify 1.17 s → 0.61 s, 21% smaller, encode 3× faster):
//!
//! ```text
//! [8B magic "OGCSRIDX"] [u32 LE format version] [u64 LE header length]
//! [header: JSON (stamps, payload digest, section lengths)]
//! [payload: self-describing sections, verbatim little-endian]
//! ```
//!
//! The payload is the in-memory representation dumped as-is: each `u32` array
//! is its bytes (a memcpy out, one memcpy back in); only the id dictionaries
//! need framing (strings are variable-length: per id, a u32 length prefix +
//! UTF-8 bytes). Section order is fixed by the header's metadata order: every
//! dictionary, then per edge type its csr-offsets / csr-targets / csc-offsets
//! / csc-targets.
//!
//! **Sections are self-describing (since format v2):** every section opens with a
//! prelude INSIDE the digested payload — a kind byte and the section's name,
//! and for adjacencies the edge's full identity stamp. The header is thereby
//! an advisory index only: everything that gives bytes meaning (which edge,
//! which orientation group, which identity) lives under the digest, and the
//! loader cross-checks each header claim against the digested prelude it
//! points at. A header lie (a label swap, a stamp swap, a shifted offset) is
//! a cross-check rejection and a fall-open, never wrong topology.
//!
//! One artifact per store, at a fixed name, covering every edge type in the
//! catalog at persist time. A query asks for a SCOPED edge set (only the
//! types it traverses — the in-memory cache is keyed the same way), so the
//! loader verifies freshness PER REQUESTED EDGE against embedded identity
//! stamps: each stamp carries the same physical-identity fields as
//! `runtime_cache::GraphIndexCacheKey` (`TableIdentity`, published dataset
//! version, staged version, native branch, Lance manifest e_tag, catalog endpoints), and
//! every requested edge must match its stamp exactly. A superset artifact
//! serves any scoped subset — extra edges and extra dictionary nodes are
//! semantically inert, since executors look adjacency up by edge name and
//! dense ids are internal to one index. An edge write changes that table's
//! stamp, so only queries touching the written edge miss; the rest keep
//! loading. Lazy-fork branches share main's physical identity and therefore
//! its artifact, mirroring the in-memory key's design.
//!
//! Failure contract: loading is fail-open. A missing, truncated, corrupt,
//! digest- or stamp-mismatched artifact logs and falls back to the in-memory
//! build; it can slow a query, never wrong it. The sha256 over the payload is
//! load-bearing for exactly the class binary makes dangerous: raw arrays have
//! no syntax, so a flipped byte parses fine and becomes silently wrong
//! topology — the digest is the end-to-end check that converts that into a
//! rejected load (~0.3 s/GiB, measured; the price of never returning wrong
//! rows from a damaged artifact).

use std::collections::HashMap;

use arrow_array::Array;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sha2::Digest as _;

use crate::db::Snapshot;
use crate::error::{OmniError, Result};
use crate::storage::StorageAdapter;

use super::{CsrIndex, GraphIndex, TypeIndex};

const MAGIC: &[u8; 8] = omnigraph_formats::engine::TRAVERSAL_MAGIC;

/// Layout version: v3 stamps include the staged pin and digested section
/// preludes. A mismatch rebuilds in memory; optimize rewrites the artifact.
const FORMAT_VERSION: u32 = omnigraph_formats::engine::traversal_index::V3;

/// Section prelude kind bytes (see the module contract).
const SECTION_DICT: u8 = 1;
const SECTION_ADJ: u8 = 2;

/// Ceiling on the artifact body accepted at load. Guards the fail-open read
/// path against a corrupt object materializing unbounded memory before parse.
/// 4 GiB covers ~400M edges with a generous dictionary.
const MAX_ARTIFACT_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Sanity ceiling on the embedded header (stamps + section metadata — small
/// even for hundreds of edge types).
const MAX_HEADER_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Header {
    /// One stamp per covered edge type: the freshness authority.
    tables: Vec<TableStamp>,
    /// sha256 (base64) over the payload bytes; see the module contract.
    payload_sha256_b64: String,
    /// Dictionary sections, in payload order.
    dicts: Vec<DictMeta>,
    /// Adjacency sections, in payload order after the dictionaries.
    adjacencies: Vec<AdjMeta>,
}

#[derive(Serialize, Deserialize)]
struct DictMeta {
    type_name: String,
    /// Number of ids (dense slots).
    count: u64,
    /// Section length in bytes.
    len: u64,
}

#[derive(Serialize, Deserialize)]
struct AdjMeta {
    edge_name: String,
    /// Section lengths in bytes, in payload order:
    /// csr_offsets, csr_targets, csc_offsets, csc_targets.
    lens: [u64; 4],
}

/// The physical identity of one edge table at persist time. Field set mirrors
/// `runtime_cache::GraphIndexCacheKey`; the two must stay in lockstep or the
/// artifact outlives the in-memory key's invalidation rules.
#[derive(Serialize, Deserialize, PartialEq, Eq, Debug, Clone)]
pub(crate) struct TableStamp {
    edge_name: String,
    /// `TableIdentity` rendered via its stable `Display` (`stable:incarnation`).
    identity: String,
    table_version: u64,
    /// The detached pin the version resolves to; `table_version` is a
    /// per-lineage counter two branches can share.
    staged_version: Option<u64>,
    table_branch: Option<String>,
    e_tag: Option<String>,
    from_type: String,
    to_type: String,
}

/// The artifact's fixed object URI under a store root.
pub(crate) fn artifact_uri(root_uri: &str) -> String {
    format!(
        "{}/__graph_index/csr-current.bin",
        root_uri.trim_end_matches('/')
    )
}

/// The stamp the CURRENT snapshot implies for one edge type; `None` when the
/// edge table is absent (not yet materialized).
fn snapshot_stamp(
    snapshot: &Snapshot,
    edge_name: &str,
    from_type: &str,
    to_type: &str,
) -> Option<TableStamp> {
    let entry = snapshot.dataset(&format!("edge:{}", edge_name))?;
    Some(TableStamp {
        edge_name: edge_name.to_string(),
        identity: entry.identity.to_string(),
        table_version: entry.published_dataset_version,
        staged_version: entry.version_metadata.staged_version(),
        table_branch: entry.native_dataset_branch.clone(),
        e_tag: entry.version_metadata.e_tag().map(str::to_string),
        from_type: from_type.to_string(),
        to_type: to_type.to_string(),
    })
}

/// Whether a decoded artifact's identity stamps are fresh for every requested
/// edge under this snapshot — the shelf's per-request freshness check
/// (`runtime_cache`): same authority as the load-time stamp verification,
/// applied to an already-decoded index.
pub(crate) fn stamps_cover_and_match(
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
    stamps: &[TableStamp],
) -> bool {
    edge_types.iter().all(|(edge_name, (from_type, to_type))| {
        match snapshot_stamp(snapshot, edge_name, from_type, to_type) {
            Some(expected) => stamps.contains(&expected),
            None => false,
        }
    })
}

fn push_u32s(out: &mut Vec<u8>, values: &[u32]) {
    out.reserve(values.len() * 4);
    for v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
}

fn parse_u32s(bytes: &[u8]) -> Result<Vec<u32>> {
    if !bytes.len().is_multiple_of(4) {
        return Err(OmniError::manifest(
            "graph index artifact u32 section has a truncated tail".to_string(),
        ));
    }
    Ok(bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| u32::from_le_bytes(*c))
        .collect())
}

/// Bounds-checked payload slicing: every section read advances a cursor and
/// must stay inside the payload, so a lying header fails loudly instead of
/// panicking or reading a neighbor section.
fn take<'a>(payload: &'a [u8], cursor: &mut usize, len: u64) -> Result<&'a [u8]> {
    let len = usize::try_from(len)
        .map_err(|_| OmniError::manifest("graph index artifact section too large".to_string()))?;
    let start = *cursor;
    let end = start
        .checked_add(len)
        .filter(|&e| e <= payload.len())
        .ok_or_else(|| {
            OmniError::manifest("graph index artifact section exceeds the payload".to_string())
        })?;
    *cursor = end;
    Ok(&payload[start..end])
}

/// Write a section prelude into the digested payload: kind byte, u32 LE name
/// length, name bytes, and (adjacency sections only) the u32-LE-length-framed
/// JSON identity stamp.
fn push_prelude(payload: &mut Vec<u8>, kind: u8, name: &str, stamp_json: Option<&[u8]>) {
    payload.push(kind);
    payload.extend_from_slice(&(name.len() as u32).to_le_bytes());
    payload.extend_from_slice(name.as_bytes());
    if let Some(stamp) = stamp_json {
        payload.extend_from_slice(&(stamp.len() as u32).to_le_bytes());
        payload.extend_from_slice(stamp);
    }
}

/// Read one section prelude at the cursor, bounds-checked. Returns the kind,
/// the section's own name, and (for adjacency preludes) its digested identity
/// stamp.
fn read_prelude(payload: &[u8], cursor: &mut usize) -> Result<(u8, String, Option<TableStamp>)> {
    let kind = take(payload, cursor, 1)?[0];
    if kind != SECTION_DICT && kind != SECTION_ADJ {
        return Err(OmniError::manifest(format!(
            "graph index artifact section prelude has unknown kind {kind}"
        )));
    }
    let name_len = u32::from_le_bytes(take(payload, cursor, 4)?.try_into().expect("fixed slice"));
    let name = std::str::from_utf8(take(payload, cursor, name_len as u64)?)
        .map_err(|_| {
            OmniError::manifest("graph index artifact section name is not UTF-8".to_string())
        })?
        .to_string();
    let stamp = if kind == SECTION_ADJ {
        let stamp_len =
            u32::from_le_bytes(take(payload, cursor, 4)?.try_into().expect("fixed slice"));
        let stamp: TableStamp = serde_json::from_slice(take(payload, cursor, stamp_len as u64)?)
            .map_err(|e| {
                OmniError::manifest(format!("graph index artifact section stamp parse: {e}"))
            })?;
        Some(stamp)
    } else {
        None
    };
    Ok((kind, name, stamp))
}

/// Serialize an index with the given per-edge stamps to the artifact bytes.
fn serialize(index: &GraphIndex, tables: Vec<TableStamp>) -> Result<Vec<u8>> {
    let (types, csr, csc) = index.parts();

    // Deterministic section order: sorted names.
    let mut type_names: Vec<&String> = types.keys().collect();
    type_names.sort();
    let mut edge_names: Vec<&String> = csr.keys().collect();
    edge_names.sort();

    let mut payload: Vec<u8> = Vec::new();
    let mut dicts = Vec::with_capacity(type_names.len());
    for name in &type_names {
        push_prelude(&mut payload, SECTION_DICT, name, None);
        let ids = types[*name].ids_array();
        let before = payload.len();
        for i in 0..ids.len() {
            let id = ids.value(i);
            payload.extend_from_slice(&(id.len() as u32).to_le_bytes());
            payload.extend_from_slice(id.as_bytes());
        }
        dicts.push(DictMeta {
            type_name: (*name).clone(),
            count: ids.len() as u64,
            len: (payload.len() - before) as u64,
        });
    }
    let mut adjacencies = Vec::with_capacity(edge_names.len());
    for name in &edge_names {
        let csr_adj = &csr[*name];
        let csc_adj = csc.get(*name).ok_or_else(|| {
            OmniError::manifest(format!("graph index misses csc for edge '{name}'"))
        })?;
        // The prelude carries the digested truth for this adjacency group:
        // its edge name and full identity stamp. Written before the arrays,
        // outside the header-declared lens.
        let stamp = tables
            .iter()
            .find(|t| &t.edge_name == *name)
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "graph index adjacency '{name}' has no identity stamp to persist"
                ))
            })?;
        let stamp_json = serde_json::to_vec(stamp).map_err(|e| {
            OmniError::manifest(format!("graph index artifact stamp serialize: {e}"))
        })?;
        push_prelude(&mut payload, SECTION_ADJ, name, Some(&stamp_json));
        let mut lens = [0u64; 4];
        for (slot, section) in [
            (0, csr_adj.offsets()),
            (1, csr_adj.targets()),
            (2, csc_adj.offsets()),
            (3, csc_adj.targets()),
        ] {
            let before = payload.len();
            push_u32s(&mut payload, section);
            lens[slot] = (payload.len() - before) as u64;
        }
        adjacencies.push(AdjMeta {
            edge_name: (*name).clone(),
            lens,
        });
    }

    let digest = base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(&payload));
    let header = serde_json::to_vec(&Header {
        tables,
        payload_sha256_b64: digest,
        dicts,
        adjacencies,
    })
    .map_err(|e| OmniError::manifest(format!("graph index artifact header serialize: {e}")))?;

    let mut out = Vec::with_capacity(MAGIC.len() + 4 + 8 + header.len() + payload.len());
    out.extend_from_slice(MAGIC);
    let version = omnigraph_formats::engine::traversal_index::FORMAT
        .select(omnigraph_formats::Purpose("optimize"), FORMAT_VERSION)
        .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
    out.extend_from_slice(&version.number().to_le_bytes());
    out.extend_from_slice(&(header.len() as u64).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&payload);
    Ok(out)
}

fn probe_version(bytes: &[u8]) -> Result<omnigraph_formats::FormatVersion> {
    let prefix = bytes
        .strip_prefix(MAGIC)
        .ok_or_else(|| OmniError::manifest("graph index artifact magic mismatch".to_string()))?;
    let number = prefix
        .first_chunk::<4>()
        .ok_or_else(|| OmniError::manifest("missing graph index artifact format".to_string()))?;
    omnigraph_formats::engine::traversal_index::FORMAT
        .admit(
            omnigraph_formats::Purpose("load"),
            u32::from_le_bytes(*number),
        )
        .map_err(|error| {
            OmniError::manifest(format!(
                "{error}; run optimize to rebuild the traversal index"
            ))
        })
}

/// Parse the artifact, verify the payload digest, verify every REQUESTED edge
/// against its embedded stamp and the snapshot's current identity, and
/// rebuild the typed index. Structural invariants of the arrays are
/// re-validated in the `from_parts` constructors before the index is trusted.
fn deserialize_verified(
    bytes: &[u8],
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
) -> Result<(GraphIndex, Vec<TableStamp>)> {
    let fixed = MAGIC.len() + 4 + 8;
    probe_version(bytes)?;
    if bytes.len() < fixed {
        return Err(OmniError::manifest(
            "truncated graph index artifact header".to_string(),
        ));
    }
    let header_len = u64::from_le_bytes(bytes[12..20].try_into().expect("fixed slice"));
    if header_len > MAX_HEADER_BYTES {
        return Err(OmniError::manifest(
            "graph index artifact header exceeds its ceiling".to_string(),
        ));
    }
    let header_len = header_len as usize;
    let header_end = fixed
        .checked_add(header_len)
        .filter(|&e| e <= bytes.len())
        .ok_or_else(|| {
            OmniError::manifest("graph index artifact header exceeds the object".to_string())
        })?;
    let header: Header = serde_json::from_slice(&bytes[fixed..header_end])
        .map_err(|e| OmniError::manifest(format!("graph index artifact header parse: {e}")))?;
    let payload = &bytes[header_end..];

    // Freshness first (cheap), digest second (one pass over the payload),
    // structure last (allocates).
    for (edge_name, (from_type, to_type)) in edge_types {
        let expected =
            snapshot_stamp(snapshot, edge_name, from_type, to_type).ok_or_else(|| {
                OmniError::manifest(format!(
                    "graph index artifact requested for absent edge table '{edge_name}'"
                ))
            })?;
        let stamped = header
            .tables
            .iter()
            .find(|t| t.edge_name == *edge_name)
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "graph index artifact does not cover edge '{edge_name}'"
                ))
            })?;
        if *stamped != expected {
            return Err(OmniError::manifest(format!(
                "graph index artifact is stale for edge '{edge_name}'"
            )));
        }
    }
    let digest = base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(payload));
    if digest != header.payload_sha256_b64 {
        return Err(OmniError::manifest(
            "graph index artifact payload digest mismatch".to_string(),
        ));
    }

    let index = decode_body(&header, payload)?;
    verify_stamped_adjacencies(&header, &index)?;
    Ok((index, header.tables))
}

/// A stamp is a freshness claim, not proof the adjacency was serialized. An
/// artifact that stamps a requested edge but carries no adjacency for it
/// would otherwise decode into an index that ERRORS at traversal dispatch
/// ("no adjacency index for edge …") instead of falling back to the scan
/// build — and the persist gate would never repair it, since the object
/// exists. Require the decoded maps to cover every stamped edge (a superset
/// of the requested set, which the freshness loop has already matched against
/// stamps), so stamp set == adjacency set exactly as the writer produces.
fn verify_stamped_adjacencies(header: &Header, index: &GraphIndex) -> Result<()> {
    for stamp in &header.tables {
        if index.csr(&stamp.edge_name).is_none() || index.csc(&stamp.edge_name).is_none() {
            return Err(OmniError::manifest(format!(
                "graph index artifact stamps edge '{}' without its adjacency",
                stamp.edge_name
            )));
        }
    }
    Ok(())
}

/// Walk the payload sections into the typed index, enforcing every invariant
/// the executors rely on. The digest only proves the payload is what the
/// writer wrote — it says nothing about internal consistency, and raw arrays
/// have no syntax to fail on, so an inconsistent writer (or a crafted object)
/// must be caught HERE by cross-checks or it becomes a panic or a silent
/// wrong answer at query time:
///
/// - allocation hints are clamped by the section's actual size, so a lying
///   `count` cannot drive an unbounded allocation before its mismatch check;
/// - each adjacency's offsets row count must equal its endpoint dictionary's
///   size + 1 (`CsrIndex::neighbors` indexes `offsets[node + 1]` unchecked
///   for any dense id the dictionary can produce);
/// - each adjacency's targets must all fall inside the OPPOSITE endpoint's
///   dictionary (a target enters the frontier and is itself looked up on the
///   next hop). Endpoints come from the artifact's own stamps, which the
///   caller has already matched against the live snapshot for requested edges.
fn decode_body(header: &Header, payload: &[u8]) -> Result<GraphIndex> {
    let mut cursor = 0usize;
    let mut type_indices: HashMap<String, TypeIndex> = HashMap::with_capacity(header.dicts.len());
    for dict in &header.dicts {
        // The digested prelude is the section's own claim of what it is; the
        // header entry is only the pointer that got us here.
        let (kind, name, _) = read_prelude(payload, &mut cursor)?;
        if kind != SECTION_DICT || name != dict.type_name {
            return Err(OmniError::manifest(format!(
                "graph index artifact header dictionary '{}' does not match the digested \
                 section prelude '{name}'",
                dict.type_name
            )));
        }
        let section = take(payload, &mut cursor, dict.len)?;
        super::check_total_id_bytes(section.len())?;
        // Every id costs at least its 4-byte length prefix, so the section
        // bounds the possible id count regardless of what `count` claims.
        let capacity_ceiling = section.len() / 4;
        let cap = usize::try_from(dict.count)
            .unwrap_or(0)
            .min(capacity_ceiling);
        let mut builder = arrow_array::builder::StringBuilder::with_capacity(cap, section.len());
        let mut d = 0usize;
        while d < section.len() {
            let end = d
                .checked_add(4)
                .filter(|&e| e <= section.len())
                .ok_or_else(|| {
                    OmniError::manifest("graph index artifact dictionary truncated".to_string())
                })?;
            let len = u32::from_le_bytes(section[d..end].try_into().expect("fixed slice")) as usize;
            d = end;
            let id_end = d
                .checked_add(len)
                .filter(|&e| e <= section.len())
                .ok_or_else(|| {
                    OmniError::manifest("graph index artifact dictionary truncated".to_string())
                })?;
            let id = std::str::from_utf8(&section[d..id_end]).map_err(|_| {
                OmniError::manifest("graph index artifact dictionary id is not UTF-8".to_string())
            })?;
            builder.append_value(id);
            d = id_end;
        }
        let ids = builder.finish();
        if ids.len() as u64 != dict.count {
            return Err(OmniError::manifest(format!(
                "graph index artifact dictionary '{}' count mismatch",
                dict.type_name
            )));
        }
        type_indices.insert(dict.type_name.clone(), TypeIndex::from_string_array(ids)?);
    }

    let dict_len = |type_name: &str| -> Result<usize> {
        type_indices
            .get(type_name)
            .map(TypeIndex::len)
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "graph index artifact misses the dictionary for type '{type_name}'"
                ))
            })
    };
    let check_adjacency = |adj_name: &str,
                           orientation: &str,
                           index: &CsrIndex,
                           keyed: usize,
                           opposite: usize|
     -> Result<()> {
        if index.offsets().len() != keyed + 1 {
            return Err(OmniError::manifest(format!(
                "graph index artifact {orientation} offsets for edge '{adj_name}' do not \
                     cover its keyed dictionary"
            )));
        }
        // `t >= opposite` also covers an empty opposite dictionary: any
        // target at all is then out of range.
        if index.targets().iter().any(|&t| (t as usize) >= opposite) {
            return Err(OmniError::manifest(format!(
                "graph index artifact {orientation} targets for edge '{adj_name}' exceed \
                     the opposite dictionary"
            )));
        }
        Ok(())
    };

    let mut csr = HashMap::with_capacity(header.adjacencies.len());
    let mut csc = HashMap::with_capacity(header.adjacencies.len());
    for adj in &header.adjacencies {
        let stamp = header
            .tables
            .iter()
            .find(|t| t.edge_name == adj.edge_name)
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "graph index artifact adjacency '{}' has no identity stamp",
                    adj.edge_name
                ))
            })?;
        // Cross-check the header's claims against the digested prelude: the
        // section's own name and identity stamp are the truth; a header that
        // disagrees (label swap, stamp swap, shifted offsets) is rejected.
        let (kind, name, prelude_stamp) = read_prelude(payload, &mut cursor)?;
        if kind != SECTION_ADJ || name != adj.edge_name {
            return Err(OmniError::manifest(format!(
                "graph index artifact header adjacency '{}' does not match the digested \
                 section prelude '{name}'",
                adj.edge_name
            )));
        }
        // Unreachable after the kind check above, but the loader is fail-open
        // end to end: a typed reject beats a panic even for impossible states.
        let Some(prelude_stamp) = prelude_stamp else {
            return Err(OmniError::manifest(format!(
                "graph index artifact adjacency section '{name}' prelude misses its stamp"
            )));
        };
        if prelude_stamp != *stamp {
            return Err(OmniError::manifest(format!(
                "graph index artifact header stamp for edge '{}' disagrees with its \
                 digested section prelude",
                adj.edge_name
            )));
        }
        let from_len = dict_len(&stamp.from_type)?;
        let to_len = dict_len(&stamp.to_type)?;

        let csr_offsets = parse_u32s(take(payload, &mut cursor, adj.lens[0])?)?;
        let csr_targets = parse_u32s(take(payload, &mut cursor, adj.lens[1])?)?;
        let csc_offsets = parse_u32s(take(payload, &mut cursor, adj.lens[2])?)?;
        let csc_targets = parse_u32s(take(payload, &mut cursor, adj.lens[3])?)?;
        let csr_index = CsrIndex::from_parts(csr_offsets, csr_targets)?;
        let csc_index = CsrIndex::from_parts(csc_offsets, csc_targets)?;
        check_adjacency(&adj.edge_name, "csr", &csr_index, from_len, to_len)?;
        check_adjacency(&adj.edge_name, "csc", &csc_index, to_len, from_len)?;
        csr.insert(adj.edge_name.clone(), csr_index);
        csc.insert(adj.edge_name.clone(), csc_index);
    }
    if cursor != payload.len() {
        return Err(OmniError::manifest(
            "graph index artifact carries unaccounted trailing bytes".to_string(),
        ));
    }
    GraphIndex::from_parts(type_indices, csr, csc)
}

/// Try to load a persisted index fresh for every edge in `edge_types` under
/// this snapshot. `None` on any miss — absent artifact, stale or missing
/// stamp, digest / parse / validation failure (logged) — so callers always
/// have the in-memory build as the fallback.
pub(crate) async fn load(
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
    adapter: &dyn StorageAdapter,
) -> Option<(GraphIndex, Vec<TableStamp>)> {
    // The owning handle's adapter: an adapter derived from the root URI would
    // bypass IO counting, any injected configuration and the handle's storage
    // binding.
    let uri = artifact_uri(snapshot.root_uri());
    let bytes = match adapter
        .read_bytes_if_exists_bounded(&uri, MAX_ARTIFACT_BYTES)
        .await
    {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return None,
        Err(e) => {
            tracing::warn!(target: "omnigraph::graph_index", error = %e, uri = %uri,
                "graph index artifact read failed; building in memory");
            return None;
        }
    };
    match deserialize_verified(&bytes, snapshot, edge_types) {
        Ok(loaded) => {
            tracing::debug!(target: "omnigraph::graph_index", uri = %uri,
                "graph index loaded from persisted artifact");
            Some(loaded)
        }
        Err(e) => {
            tracing::debug!(target: "omnigraph::graph_index", error = %e, uri = %uri,
                "graph index artifact rejected; building in memory");
            None
        }
    }
}

/// One stamp per covered edge type, sorted; `None` when any covered edge
/// table is absent from the snapshot, which has then no complete identity to
/// stamp.
fn snapshot_stamps(
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
) -> Option<Vec<TableStamp>> {
    let mut tables = Vec::with_capacity(edge_types.len());
    for (edge_name, (from_type, to_type)) in edge_types {
        tables.push(snapshot_stamp(snapshot, edge_name, from_type, to_type)?);
    }
    tables.sort_by(|a, b| a.edge_name.cmp(&b.edge_name));
    Some(tables)
}

/// The artifact's URI and bytes for `index` (covering `edge_types`) at this
/// snapshot; `Ok(None)` when any covered edge table is absent from the
/// snapshot.
pub(crate) fn artifact_body(
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
    index: &GraphIndex,
) -> Result<Option<(String, Vec<u8>)>> {
    let Some(tables) = snapshot_stamps(snapshot, edge_types) else {
        return Ok(None);
    };
    Ok(Some((
        artifact_uri(snapshot.root_uri()),
        serialize(index, tables)?,
    )))
}

/// Persist `index` (covering `edge_types`) for this snapshot in one call.
/// `Ok(None)` when any covered edge table is absent from the snapshot — a
/// partially-materialized store has no complete identity to stamp. Tests
/// only: `optimize`, the one writer (see the module contract), writes
/// [`artifact_body`] from a task it awaits, so a dropped run cannot drop the
/// write.
#[cfg(test)]
pub(crate) async fn save(
    snapshot: &Snapshot,
    adapter: &dyn StorageAdapter,
    edge_types: &HashMap<String, (String, String)>,
    index: &GraphIndex,
) -> Result<Option<String>> {
    let Some((uri, body)) = artifact_body(snapshot, edge_types, index)? else {
        return Ok(None);
    };
    adapter.write_bytes(&uri, &body).await?;
    Ok(Some(uri))
}

/// The bytes `serialize` writes for `edge_types` at this snapshot before any
/// edge: the 20-byte prefix, every section prelude, one extra `u32` per offset
/// array, and the header. The first value has the header's count and length
/// fields at their shortest, a lower bound on the object; the second at their
/// widest, a safe start for [`ArtifactCount`]. `None` when any covered edge
/// table is absent.
pub(crate) fn fixed_bytes(
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
) -> Result<Option<(u64, u64)>> {
    let Some(tables) = snapshot_stamps(snapshot, edge_types) else {
        return Ok(None);
    };
    fixed_bytes_for(&tables).map(Some)
}

fn fixed_bytes_for(tables: &[TableStamp]) -> Result<(u64, u64)> {
    let mut type_names = tables
        .iter()
        .flat_map(|table| [table.from_type.as_str(), table.to_type.as_str()])
        .collect::<Vec<_>>();
    type_names.sort_unstable();
    type_names.dedup();
    let mut fixed = (MAGIC.len() + 4 + 8) as u64;
    for name in &type_names {
        fixed += 1 + 4 + name.len() as u64;
    }
    for table in tables {
        let stamp_json = serde_json::to_vec(table).map_err(|e| {
            OmniError::manifest(format!("graph index artifact stamp serialize: {e}"))
        })?;
        // The prelude, then the extra offset entry of the CSR and the CSC.
        fixed += 1 + 4 + table.edge_name.len() as u64 + 4 + stamp_json.len() as u64 + 2 * 4;
    }
    let header = |field: u64| -> Result<u64> {
        serde_json::to_vec(&Header {
            tables: tables.to_vec(),
            payload_sha256_b64: base64::engine::general_purpose::STANDARD.encode([0u8; 32]),
            dicts: type_names
                .iter()
                .map(|name| DictMeta {
                    type_name: (*name).to_string(),
                    count: field,
                    len: field,
                })
                .collect(),
            adjacencies: tables
                .iter()
                .map(|table| AdjMeta {
                    edge_name: table.edge_name.clone(),
                    lens: [field; 4],
                })
                .collect(),
        })
        .map(|header| header.len() as u64)
        .map_err(|e| OmniError::manifest(format!("graph index artifact header serialize: {e}")))
    };
    Ok((fixed + header(0)?, fixed + header(u64::MAX)?))
}

/// A running upper bound on the artifact a counting build would write. It
/// starts at the fixed bytes with the widest header and only grows: each new
/// id of a node type adds its dictionary entry and one `u32` in every CSR
/// offset array whose source type it is and every CSC offset array whose
/// destination type it is; each edge adds its two targets.
pub(crate) struct ArtifactCount {
    counted: u64,
    limit: u64,
    per_id: HashMap<String, u64>,
}

impl ArtifactCount {
    pub(crate) fn new(
        fixed_widest: u64,
        limit: u64,
        edge_types: &HashMap<String, (String, String)>,
    ) -> Self {
        let mut per_id = HashMap::new();
        for (from_type, to_type) in edge_types.values() {
            *per_id.entry(from_type.clone()).or_insert(0) += 4;
            *per_id.entry(to_type.clone()).or_insert(0) += 4;
        }
        Self {
            counted: fixed_widest,
            limit,
            per_id,
        }
    }

    pub(crate) fn add_ids(&mut self, type_name: &str, ids: &[String]) {
        let widen = self.per_id.get(type_name).copied().unwrap_or(0);
        for id in ids {
            self.counted = self.counted.saturating_add(4 + id.len() as u64 + widen);
        }
    }

    pub(crate) fn add_edges(&mut self, edges: u64) {
        self.counted = self.counted.saturating_add(edges.saturating_mul(8));
    }

    pub(crate) fn passed(&self) -> bool {
        self.counted > self.limit
    }

    pub(crate) fn counted(&self) -> u64 {
        self.counted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn u32_codec_round_trips() {
        let values = vec![0u32, 1, 42, u32::MAX, 7];
        let mut bytes = Vec::new();
        push_u32s(&mut bytes, &values);
        assert_eq!(parse_u32s(&bytes).unwrap(), values);
        assert_eq!(parse_u32s(&[]).unwrap(), Vec::<u32>::new());
    }

    #[test]
    fn u32_codec_rejects_truncated_tail() {
        assert!(parse_u32s(&[1u8, 2, 3]).is_err());
    }

    fn sample_index() -> GraphIndex {
        let mut types = HashMap::new();
        types.insert(
            "Person".to_string(),
            TypeIndex::from_ids(vec!["a".into(), "b".into(), "c".into()]).unwrap(),
        );
        let mut csr = HashMap::new();
        csr.insert(
            "Knows".to_string(),
            CsrIndex::build(3, &[(0, 1), (1, 2), (0, 2)]),
        );
        let mut csc = HashMap::new();
        csc.insert(
            "Knows".to_string(),
            CsrIndex::build(3, &[(1, 0), (2, 1), (2, 0)]),
        );
        GraphIndex::from_parts(types, csr, csc).unwrap()
    }

    fn sample_stamp() -> TableStamp {
        TableStamp {
            edge_name: "Knows".to_string(),
            identity: "0000000000000001:0000000000000002".to_string(),
            table_version: 7,
            staged_version: Some(1 << 63 | 7),
            table_branch: None,
            e_tag: Some("etag-1".to_string()),
            from_type: "Person".to_string(),
            to_type: "Person".to_string(),
        }
    }

    /// The pre-check's lower bound and the counting build's bound bracket the
    /// bytes `serialize` writes.
    #[test]
    fn size_bounds_bracket_the_serialized_artifact() {
        let index = sample_index();
        let tables = vec![sample_stamp()];
        let actual = serialize(&index, tables.clone()).unwrap().len() as u64;
        let (shortest, widest) = fixed_bytes_for(&tables).unwrap();
        let edges = 3;
        assert!(
            shortest + 8 * edges <= actual,
            "{shortest} + edges vs {actual}"
        );
        let mut edge_types = HashMap::new();
        edge_types.insert(
            "Knows".to_string(),
            ("Person".to_string(), "Person".to_string()),
        );
        let mut count = ArtifactCount::new(widest, u64::MAX, &edge_types);
        let ids = index.parts().0["Person"].ids_array();
        let owned: Vec<String> = (0..ids.len()).map(|i| ids.value(i).to_string()).collect();
        count.add_ids("Person", &owned);
        count.add_edges(edges);
        assert!(actual <= count.counted(), "{actual} vs {}", count.counted());
        // Exact apart from the header's count and length digits.
        let digits = 19 * (2 + 4);
        assert!(
            count.counted() - actual <= digits,
            "{}",
            count.counted() - actual
        );
    }

    /// Header/payload halves round-trip. Stamp verification against a live
    /// snapshot rides the integration tests in `tests/integration/traversal_adaptive.rs`.
    #[test]
    fn artifact_round_trips_binary() {
        let index = sample_index();
        let emitted = serialize(&index, vec![sample_stamp()]).unwrap();
        let bytes = crate::specimen::specimen(
            omnigraph_formats::engine::traversal_index::FORMAT.id,
            FORMAT_VERSION,
            "csr-current.bin",
            &emitted,
            crate::specimen::Description {
                input: "Person nodes a, b and c. Knows edges a to b, b to c and a to c. Table 1:2 at version 7 with a staged pin and etag-1.",
                expected: "The stamped Knows adjacency contains b and c as neighbors of a, and a and b as predecessors of c.",
                varying: "none",
            },
        );
        assert_eq!(emitted, bytes);
        assert_eq!(&bytes[..8], MAGIC);
        assert_eq!(probe_version(&bytes).unwrap().number(), FORMAT_VERSION);
        for size in 0..12 {
            assert!(probe_version(&bytes[..size]).is_err());
        }
        let mut future = bytes[..12].to_vec();
        future[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(
            probe_version(&future)
                .unwrap_err()
                .to_string()
                .contains("graph.traversal_index")
        );

        let fixed = MAGIC.len() + 4 + 8;
        let header_len = u64::from_le_bytes(bytes[12..20].try_into().unwrap()) as usize;
        let header: Header = serde_json::from_slice(&bytes[fixed..fixed + header_len]).unwrap();
        let payload = &bytes[fixed + header_len..];
        assert_eq!(
            base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(payload)),
            header.payload_sha256_b64,
        );

        let decoded = decode_body(&header, payload).unwrap();
        verify_stamped_adjacencies(&header, &decoded).unwrap();
        assert_eq!(
            decoded.type_index("Person").unwrap().ids_array(),
            &arrow_array::StringArray::from(vec!["a", "b", "c"])
        );
        assert_eq!(decoded.csr("Knows").unwrap().neighbors(0), [1, 2]);
        assert_eq!(decoded.csc("Knows").unwrap().neighbors(2), [1, 0]);

        // Rebuild through the section walk (bypassing the snapshot-stamp
        // check, which needs a live snapshot).
        let mut cursor = 0usize;
        let dict = &header.dicts[0];
        let (kind, name, _) = read_prelude(payload, &mut cursor).unwrap();
        assert_eq!((kind, name.as_str()), (SECTION_DICT, "Person"));
        let _ = take(payload, &mut cursor, dict.len).unwrap();
        let adj = &header.adjacencies[0];
        let (kind, name, stamp) = read_prelude(payload, &mut cursor).unwrap();
        assert_eq!((kind, name.as_str()), (SECTION_ADJ, "Knows"));
        assert_eq!(stamp.unwrap(), sample_stamp());
        let offs = parse_u32s(take(payload, &mut cursor, adj.lens[0]).unwrap()).unwrap();
        let tgts = parse_u32s(take(payload, &mut cursor, adj.lens[1]).unwrap()).unwrap();
        let rebuilt = CsrIndex::from_parts(offs, tgts).unwrap();
        let mut n: Vec<u32> = rebuilt.neighbors(0).to_vec();
        n.sort_unstable();
        assert_eq!(n, vec![1, 2]);
    }

    #[test]
    fn corrupted_payload_changes_the_digest() {
        let index = sample_index();
        let mut bytes = serialize(&index, vec![sample_stamp()]).unwrap();
        let fixed = MAGIC.len() + 4 + 8;
        let header_len = u64::from_le_bytes(bytes[12..20].try_into().unwrap()) as usize;
        let header: Header = serde_json::from_slice(&bytes[fixed..fixed + header_len]).unwrap();
        // Flip one byte in the payload — a "valid" u32 either way; only the
        // digest can catch it.
        let last = bytes.len() - 1;
        bytes[last] ^= 0x01;
        let payload = &bytes[fixed + header_len..];
        assert_ne!(
            base64::engine::general_purpose::STANDARD.encode(sha2::Sha256::digest(payload)),
            header.payload_sha256_b64,
        );
    }

    #[test]
    fn take_rejects_out_of_bounds_sections() {
        let payload = [0u8; 8];
        let mut cursor = 0usize;
        assert!(take(&payload, &mut cursor, 8).is_ok());
        assert!(take(&payload, &mut cursor, 1).is_err());
        let mut cursor = 0usize;
        assert!(take(&payload, &mut cursor, 9).is_err());
    }

    /// Split serialized bytes into (header, payload) for direct decode_body
    /// attacks (bypassing the digest/stamp stages, which have their own tests).
    fn split(bytes: &[u8]) -> (Header, Vec<u8>) {
        let fixed = MAGIC.len() + 4 + 8;
        let header_len = u64::from_le_bytes(bytes[12..20].try_into().unwrap()) as usize;
        let header: Header = serde_json::from_slice(&bytes[fixed..fixed + header_len]).unwrap();
        (header, bytes[fixed + header_len..].to_vec())
    }

    // A lying header `count` must not drive the allocation — the clamp bounds
    // it by the section size and the mismatch check rejects the artifact.
    #[test]
    fn crafted_dictionary_count_is_rejected_without_allocating() {
        let bytes = serialize(&sample_index(), vec![sample_stamp()]).unwrap();
        let (mut header, payload) = split(&bytes);
        header.dicts[0].count = 1 << 40;
        let err = decode_body(&header, &payload).unwrap_err();
        assert!(err.to_string().contains("count mismatch"), "{err}");
    }

    // Offsets must cover the keyed dictionary, or a valid dense seed id
    // panics inside `neighbors` at query time.
    #[test]
    fn crafted_short_offsets_are_rejected() {
        let mut types = HashMap::new();
        types.insert(
            "Person".to_string(),
            TypeIndex::from_ids(vec!["a".into(), "b".into(), "c".into()]).unwrap(),
        );
        // Adjacency built for TWO nodes while the dictionary has three.
        let mut csr = HashMap::new();
        csr.insert("Knows".to_string(), CsrIndex::build(2, &[(0, 1)]));
        let mut csc = HashMap::new();
        csc.insert("Knows".to_string(), CsrIndex::build(2, &[(1, 0)]));
        let index = GraphIndex::from_parts(types, csr, csc).unwrap();
        let bytes = serialize(&index, vec![sample_stamp()]).unwrap();
        let (header, payload) = split(&bytes);
        let err = decode_body(&header, &payload).unwrap_err();
        assert!(err.to_string().contains("do not cover"), "{err}");
    }

    // A target outside the opposite dictionary enters the frontier and panics
    // on the next hop's `neighbors` call.
    #[test]
    fn crafted_out_of_range_target_is_rejected() {
        let mut types = HashMap::new();
        types.insert(
            "Person".to_string(),
            TypeIndex::from_ids(vec!["a".into(), "b".into(), "c".into()]).unwrap(),
        );
        let mut csr = HashMap::new();
        // Target 7 has no dictionary slot.
        csr.insert("Knows".to_string(), CsrIndex::build(3, &[(0, 7)]));
        let mut csc = HashMap::new();
        csc.insert("Knows".to_string(), CsrIndex::build(3, &[(1, 0)]));
        let index = GraphIndex::from_parts(types, csr, csc).unwrap();
        let bytes = serialize(&index, vec![sample_stamp()]).unwrap();
        let (header, payload) = split(&bytes);
        let err = decode_body(&header, &payload).unwrap_err();
        assert!(err.to_string().contains("exceed"), "{err}");
    }

    // A stamp without its adjacency must be rejected at load, or traversal
    // dispatch errors ("no adjacency index") instead of falling back to the
    // scan build.
    #[test]
    fn stamp_without_an_adjacency_is_rejected() {
        // An index carrying only dictionaries — no adjacency for the stamped
        // edge (the class a writer bug or crafted object would produce).
        let mut types = HashMap::new();
        types.insert(
            "Person".to_string(),
            TypeIndex::from_ids(vec!["a".into()]).unwrap(),
        );
        let empty = GraphIndex::from_parts(types, HashMap::new(), HashMap::new()).unwrap();
        let bytes = serialize(&empty, vec![sample_stamp()]).unwrap();
        let (header, payload) = split(&bytes);
        let index = decode_body(&header, &payload).unwrap();
        let err = verify_stamped_adjacencies(&header, &index).unwrap_err();
        assert!(err.to_string().contains("without its adjacency"), "{err}");
    }

    // An adjacency whose edge has no identity stamp is undecodable — the
    // stamps carry the endpoint types the cross-checks need.
    #[test]
    fn adjacency_without_a_stamp_is_rejected() {
        let bytes = serialize(&sample_index(), vec![sample_stamp()]).unwrap();
        let (mut header, payload) = split(&bytes);
        header.tables.clear();
        let err = decode_body(&header, &payload).unwrap_err();
        assert!(err.to_string().contains("identity stamp"), "{err}");
    }

    /// Two same-endpoint edge types plus a stamp for each — the label-swap
    /// counterexample's setting (PR #544 review finding 2).
    fn two_edge_index_and_stamps() -> (GraphIndex, Vec<TableStamp>) {
        let mut types = HashMap::new();
        types.insert(
            "Person".to_string(),
            TypeIndex::from_ids(vec!["a".into(), "b".into(), "c".into()]).unwrap(),
        );
        let mut csr = HashMap::new();
        let mut csc = HashMap::new();
        csr.insert("Knows".to_string(), CsrIndex::build(3, &[(0, 1), (0, 2)]));
        csc.insert("Knows".to_string(), CsrIndex::build(3, &[(1, 0), (2, 0)]));
        csr.insert("Likes".to_string(), CsrIndex::build(3, &[(1, 2)]));
        csc.insert("Likes".to_string(), CsrIndex::build(3, &[(2, 1)]));
        let index = GraphIndex::from_parts(types, csr, csc).unwrap();
        let mut likes_stamp = sample_stamp();
        likes_stamp.edge_name = "Likes".to_string();
        likes_stamp.table_version = 9;
        (index, vec![sample_stamp(), likes_stamp])
    }

    // The label swap: exchange the two adjacency labels in the header only.
    // Payload, digest, lengths, and stamps all stay intact; the digested
    // section preludes are what catches the reinterpretation.
    #[test]
    fn header_label_swap_is_rejected_by_the_section_prelude() {
        let (index, stamps) = two_edge_index_and_stamps();
        let bytes = serialize(&index, stamps).unwrap();
        let (mut header, payload) = split(&bytes);
        assert_eq!(header.adjacencies.len(), 2);
        header.adjacencies.swap(0, 1);
        let err = decode_body(&header, &payload).unwrap_err();
        assert!(err.to_string().contains("section prelude"), "{err}");
    }

    // The stamp swap: reassign the two edges' identity stamps to each other in
    // the header. Every stamp is individually valid, so freshness would pass;
    // the digested prelude stamp is what catches the reassignment.
    #[test]
    fn header_stamp_swap_is_rejected_by_the_section_prelude() {
        let (index, stamps) = two_edge_index_and_stamps();
        let bytes = serialize(&index, stamps).unwrap();
        let (mut header, payload) = split(&bytes);
        assert_eq!(header.tables.len(), 2);
        let knows_pos = header
            .tables
            .iter()
            .position(|t| t.edge_name == "Knows")
            .unwrap();
        let likes_pos = header
            .tables
            .iter()
            .position(|t| t.edge_name == "Likes")
            .unwrap();
        header.tables[knows_pos].table_version = 9;
        header.tables[likes_pos].table_version = 7;
        let err = decode_body(&header, &payload).unwrap_err();
        assert!(err.to_string().contains("disagrees"), "{err}");
    }

    // The whole-index differential oracle: serialize -> decode_body must
    // reconstruct every dictionary and both orientations of every adjacency
    // byte-for-byte, not just the first sections (which the round-trip walk
    // above spot-checks).
    #[test]
    fn v2_round_trip_reconstructs_the_whole_index() {
        let (index, stamps) = two_edge_index_and_stamps();
        let bytes = serialize(&index, stamps).unwrap();
        let (header, payload) = split(&bytes);
        let decoded = decode_body(&header, &payload).unwrap();
        for edge in ["Knows", "Likes"] {
            for (orig, dec) in [
                (index.csr(edge).unwrap(), decoded.csr(edge).unwrap()),
                (index.csc(edge).unwrap(), decoded.csc(edge).unwrap()),
            ] {
                assert_eq!(orig.offsets(), dec.offsets(), "offsets for {edge}");
                assert_eq!(orig.targets(), dec.targets(), "targets for {edge}");
            }
        }
        assert_eq!(
            index.type_index("Person").unwrap().ids_array(),
            decoded.type_index("Person").unwrap().ids_array(),
        );
    }

    #[test]
    fn duplicate_dictionary_ids_are_refused() {
        assert!(TypeIndex::from_ids(vec!["a".into(), "a".into()]).is_err());
    }

    #[test]
    fn loading_a_dictionary_holds_each_id_once_issue_1337() {
        let count = 100_000usize;
        let ids: Vec<String> = (0..count)
            .map(|i| format!("00000000-0000-4000-8000-{i:012x}"))
            .collect();
        let mut type_indices = HashMap::new();
        type_indices.insert("Doc".to_string(), TypeIndex::from_ids(ids).unwrap());
        let index = GraphIndex::from_parts(type_indices, HashMap::new(), HashMap::new()).unwrap();
        let bytes = serialize(&index, Vec::new()).unwrap();
        let header_len = u64::from_le_bytes(bytes[12..20].try_into().unwrap()) as usize;
        let header: Header = serde_json::from_slice(&bytes[20..20 + header_len]).unwrap();
        let decoded = decode_body(&header, &bytes[20 + header_len..]).unwrap();
        let doc = decoded.type_index("Doc").unwrap();
        assert_eq!(doc.len(), count);
        let bytes_per_id = doc.memory_bytes() as f64 / count as f64;
        assert!(
            bytes_per_id <= 56.0,
            "expected <= 56 B/ID, got {bytes_per_id:.2} B/ID ({} bytes)",
            doc.memory_bytes()
        );
    }

    #[test]
    fn invalid_adjacency_structure_is_refused() {
        // offsets not zero-based
        assert!(CsrIndex::from_parts(vec![1, 2], vec![0, 0]).is_err());
        // offsets not monotone
        assert!(CsrIndex::from_parts(vec![0, 2, 1], vec![0, 0]).is_err());
        // final offset does not cover targets
        assert!(CsrIndex::from_parts(vec![0, 1], vec![0, 0]).is_err());
        // valid
        assert!(CsrIndex::from_parts(vec![0, 1, 2], vec![1, 0]).is_ok());
    }
}
