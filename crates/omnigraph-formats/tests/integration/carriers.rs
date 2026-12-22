//! Pin the current encodings separately from the generated inventory.
//! Removing a use requires an explicit change to the pin. A lock owner
//! must always contend on the same key.

use std::fs;
use std::path::Path;

use omnigraph_formats::{Evidence, Format, Location, Locator, all};
use toml::Table;

#[path = "carriers/owners.rs"]
mod owners;

fn existing() -> Table {
    include_str!("carriers/existing.toml").parse().unwrap()
}

fn retained(row: &Format, pin: &toml::Value) -> Result<(), String> {
    let locator = match row.locator {
        Locator::Magic(bytes) => format!("magic {}", bytes.escape_ascii()),
        Locator::MagicU32(bytes) => format!("magic {} + u32le", bytes.escape_ascii()),
        other => format!("{other:?}"),
    };
    for (key, current) in [
        ("location", format!("{:?}", row.location)),
        ("locator", locator),
        ("lifetime", format!("{:?}", row.lifetime)),
    ] {
        let expected = obligation(row.id, pin.as_table().unwrap(), key)?;
        if current != expected {
            return Err(format!(
                "{}: changed {key} from {expected} to {current}",
                row.id
            ));
        }
    }
    let readers = pin
        .get("readers")
        .and_then(toml::Value::as_table)
        .ok_or_else(|| format!("{}: missing retained readers", row.id))?;
    for (number, purposes) in readers {
        let number: u32 = number.parse().unwrap();
        for purpose in purposes.as_array().unwrap() {
            let name = purpose.as_str().unwrap();
            if !row
                .versions
                .iter()
                .any(|v| v.number == number && v.read_by.iter().any(|p| p.0 == name))
            {
                return Err(format!(
                    "{}: lost retained v{number} reader for {name}",
                    row.id
                ));
            }
        }
    }
    Ok(())
}

fn obligation<'a>(id: &str, rule: &'a Table, name: &str) -> Result<&'a str, String> {
    rule.get(name)
        .and_then(toml::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{id}: missing {name}"))
}

fn new_format(row: &Format, rule: &Table) -> Result<(), String> {
    let id = row.id;
    if row.owner.trim().is_empty() {
        return Err(format!("{id}: missing owner"));
    }
    // Lifetime is mandatory on Format. Retirement also needs the condition
    // specific to this format that discharges the lifetime's obligation.
    obligation(id, rule, "retire_when")?;
    match row.locator {
        Locator::Json("format_version") | Locator::MagicU32(_) => {}
        Locator::Json(_) => return Err(format!("{id}: new JSON requires format_version")),
        Locator::Metadata(key) => {
            if key.trim().is_empty() {
                return Err(format!("{id}: missing metadata key"));
            }
            obligation(id, rule, "metadata_map")?;
        }
        _ => return Err(format!("{id}: missing approved carrier or locator")),
    }
    if row.versions.is_empty() {
        return Err(format!("{id}: missing version"));
    }
    for v in row.versions {
        let purposes = v.read_by.iter().chain(v.written_by);
        if purposes.clone().next().is_none() || purposes.into_iter().any(|p| p.0.trim().is_empty())
        {
            return Err(format!("{id} v{}: missing purpose", v.number));
        }
        if !v.evidence.contains(&Evidence::Specimen) {
            return Err(format!("{id} v{}: missing writer evidence", v.number));
        }
    }
    Ok(())
}

#[test]
fn carrier_contracts_are_preserved() {
    let mut old = existing();
    let mut new = include_str!("carriers/new.toml").parse::<Table>().unwrap();
    for row in all() {
        let pin = if let Some(pin) = old.remove(row.id) {
            pin
        } else {
            let rule = new.remove(row.id).unwrap_or_else(|| {
                panic!("{}: missing retirement rule in carriers/new.toml", row.id)
            });
            new_format(row, rule.as_table().unwrap()).unwrap();
            for version in row.versions {
                check_specimen(row, version.number);
            }
            rule
        };
        retained(row, &pin).unwrap();
        if matches!(row.locator, Locator::Json(_)) || pin.get("width").is_some() {
            let width = obligation(row.id, pin.as_table().unwrap(), "width").unwrap();
            owners::check_fields(row, width);
        }
    }
    assert!(
        old.is_empty(),
        "missing retained formats: {:?}",
        old.keys().collect::<Vec<_>>()
    );
    assert!(
        new.is_empty(),
        "stale or duplicate rules: {:?}",
        new.keys().collect::<Vec<_>>()
    );
}

fn check_specimen(row: &Format, version: u32) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("specimens")
        .join(row.id)
        .join(format!("v{version}"));
    let metadata = fs::read_to_string(dir.join("metadata.toml"))
        .unwrap_or_else(|e| panic!("{} v{version}: missing writer specimen: {e}", row.id))
        .parse::<Table>()
        .unwrap();
    let files = metadata["files"].as_table().unwrap();
    assert!(!files.is_empty(), "{} v{version}: empty specimen", row.id);
    for file in files.keys() {
        let bytes = fs::read(dir.join(file)).unwrap();
        check_bytes(row, version, &bytes)
            .unwrap_or_else(|e| panic!("{} v{version} {file}: {e}", row.id));
    }
}

fn check_bytes(row: &Format, version: u32, bytes: &[u8]) -> Result<(), &'static str> {
    match row.locator {
        Locator::Json(_) => {
            let value: serde_json::Value =
                serde_json::from_slice(bytes).map_err(|_| "invalid JSON")?;
            if value["format"].as_str() != Some(row.id) {
                return Err("missing or wrong format id");
            }
            if value["format_version"].as_u64() != Some(u64::from(version)) {
                return Err("missing or wrong format_version");
            }
        }
        Locator::MagicU32(magic) => {
            let prefix = bytes.first_chunk::<20>().ok_or("missing binary prefix")?;
            if &prefix[..8] != magic || prefix[8..12] != version.to_le_bytes() {
                return Err("wrong magic or little-endian u32 version");
            }
            let size = u64::from_le_bytes(prefix[12..20].try_into().unwrap());
            let len = usize::try_from(size).map_err(|_| "invalid header size")?;
            let header = bytes[20..].get(..len).ok_or("truncated header")?;
            serde_json::from_slice::<serde_json::Value>(header)
                .map_err(|_| "invalid JSON header")?;
        }
        // The dataset owner verifies the metadata on the pinned dataset.
        Locator::Metadata(_) => {}
        _ => return Err("unsupported new carrier"),
    }
    Ok(())
}

#[path = "carriers/tests.rs"]
mod tests;
