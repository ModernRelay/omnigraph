use super::*;
use omnigraph_formats::{Lifetime, Purpose, Version, cluster};

fn sample(locator: Locator) -> Format {
    Format {
        id: "example.record",
        owner: "omnigraph-cluster",
        lifetime: Lifetime::Rewritten,
        location: Location::Cluster("example"),
        locator,
        versions: &[Version {
            number: 1,
            read_by: &[Purpose("recover")],
            written_by: &[Purpose("record")],
            evidence: &[Evidence::Specimen],
        }],
    }
}

#[test]
fn a_lock_cannot_move_or_lose_a_current_reader() {
    let lock = &cluster::lock::FORMAT;
    let pin = &existing()[lock.id];
    let moved = Format {
        location: Location::Cluster("__cluster/lock-v4.json"),
        ..*lock
    };
    let renamed = Format {
        locator: Locator::Json("format_version"),
        ..*lock
    };
    let dropped = Format {
        versions: &lock.versions[1..],
        ..*lock
    };
    for (row, problem) in [
        (moved, "location"),
        (renamed, "locator"),
        (dropped, "lost retained v1 reader"),
    ] {
        let error = retained(&row, pin).unwrap_err();
        assert!(
            error.contains(lock.id) && error.contains(problem),
            "{error}"
        );
    }
}

#[test]
fn future_formats_require_a_retirement_condition_and_writer_evidence() {
    let row = sample(Locator::Json("format_version"));
    let mut rule = Table::new();
    assert!(new_format(&row, &rule).unwrap_err().contains("retire_when"));
    rule.insert(
        "retire_when".into(),
        "All pending records have settled".into(),
    );
    new_format(&row, &rule).unwrap();
    let missing = Format {
        versions: &[Version {
            number: 1,
            read_by: &[Purpose("recover")],
            written_by: &[],
            evidence: &[],
        }],
        ..row
    };
    let error = new_format(&missing, &rule).unwrap_err();
    assert!(error.contains(row.id) && error.contains("writer evidence"));
    let metadata = sample(Locator::Metadata("example:version"));
    assert!(
        new_format(&metadata, &rule)
            .unwrap_err()
            .contains("metadata_map")
    );
    rule.insert("metadata_map".into(), "schema".into());
    new_format(&metadata, &rule).unwrap();
    assert!(new_format(&sample(Locator::Json("version")), &rule).is_err());
    assert!(new_format(&sample(Locator::Magic(b"EXMP0001")), &rule).is_err());
}

#[test]
fn json_identifies_the_format_and_version_independently_of_field_order() {
    let row = sample(Locator::Json("format_version"));
    for bytes in [
        br#"{"format":"example.record","format_version":1,"state":"ready"}"#,
        br#"{"state":"ready","format_version":1,"format":"example.record"}"#,
    ] {
        check_bytes(&row, 1, bytes).unwrap();
    }
    for body in [
        r#"{"format_version":1}"#,
        r#"{"format":"other","format_version":1}"#,
        r#"{"format":"example.record","version":1}"#,
        r#"{"format":"example.record","format_version":"ready"}"#,
    ] {
        assert!(check_bytes(&row, 1, body.as_bytes()).is_err());
    }
}

#[test]
fn binary_carriers_pin_magic_width_byte_order_and_json_header() {
    let row = sample(Locator::MagicU32(b"EXAMPLE!"));
    let mut bytes = b"EXAMPLE!".to_vec();
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&2u64.to_le_bytes());
    bytes.extend_from_slice(b"{}payload");
    check_bytes(&row, 1, &bytes).unwrap();
    for offset in [0, 8, 19, 20] {
        let mut changed = bytes.clone();
        changed[offset] ^= 1;
        assert!(check_bytes(&row, 1, &changed).is_err());
    }
    assert!(check_bytes(&row, 1, &bytes[..19]).is_err());
}
