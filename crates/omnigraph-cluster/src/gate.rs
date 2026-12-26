//! The operation chooses the ledger purpose. A second use of the same
//! snapshot checks its captured version again, without another storage read.

use crate::{CLUSTER_STATE_FILE, Diagnostic};
use omnigraph_formats::cluster::{
    deployment_authorization, ledger, prepared_create, prepared_schema_apply,
    prepared_schema_settlement,
};
use omnigraph_formats::{Format, FormatVersion, Purpose, Refusal};
use serde::{Deserialize, de::IgnoredAny};
use serde_json::Value;

pub(crate) const STATUS: Purpose = Purpose("Rust status_config_dir");
pub(crate) const PLAN: Purpose = Purpose("plan comparison");
pub(crate) const PLAN_READ: Purpose = Purpose("plan read authorization");
pub(crate) const OBSERVE: Purpose = Purpose("observe metadata");
pub(crate) const LIVE: Purpose = Purpose("live observation");
pub(crate) const CLI_STATUS: Purpose = Purpose("CLI status");
pub(crate) const INSPECT: Purpose = Purpose("deployment inspection");
pub(crate) const PREFLIGHT: Purpose = Purpose("deployment preflight");
pub(crate) const GRAPH: Purpose = Purpose("graph access");
pub(crate) const SERVE: Purpose = Purpose("serve");
pub(crate) const STAMP: Purpose = Purpose("admission stamp");
pub(crate) const UPDATE: Purpose = Purpose("update");
pub(crate) const BOOTSTRAP: Purpose = Purpose("bootstrap");
pub(crate) const OPERATION: Purpose = Purpose("operation");
pub(crate) const DEPLOY: Purpose = Purpose("deploy");
pub(crate) const AUTHORIZE: Purpose = Purpose("validate ledger");

pub(crate) fn ledger_refusal(error: Refusal) -> Diagnostic {
    Diagnostic::error(
        "unsupported_state_version",
        CLUSTER_STATE_FILE,
        format!("{error}. Use the build that wrote this cluster or initialize a new root."),
    )
}

pub(crate) fn ledger(purpose: Purpose, found: u32) -> Result<FormatVersion, Diagnostic> {
    ledger::FORMAT.admit(purpose, found).map_err(ledger_refusal)
}

// A derived struct rejects missing and duplicate locator fields. Require
// object syntax explicitly since Serde also accepts positional sequences.
pub(crate) fn header<'de, T: Deserialize<'de>>(text: &'de str) -> Result<T, String> {
    if !text.trim_start().starts_with('{') {
        return Err("expected a JSON object".into());
    }
    serde_json::from_str(text).map_err(|error| error.to_string())
}

#[derive(Deserialize)]
struct LedgerHeader {
    version: u32,
    outstanding: Option<IgnoredAny>,
}

#[derive(Deserialize)]
pub(crate) struct OperationHeader {
    pub(crate) version: u32,
}

#[derive(Deserialize)]
pub(crate) struct BundleHeader {
    pub(crate) version: u32,
}

pub(crate) fn number(value: &Value, key: &str) -> Result<u32, String> {
    value
        .get(key)
        .and_then(Value::as_u64)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| format!("missing or invalid {key}"))
}

fn invalid(message: String) -> Diagnostic {
    Diagnostic::error("invalid_state_json", CLUSTER_STATE_FILE, message)
}

fn check_child(value: &Value, format: &'static Format, purpose: Purpose) -> Result<(), Diagnostic> {
    let found = number(value, "version").map_err(invalid)?;
    format.admit(purpose, found).map_err(|error| {
        Diagnostic::error(
            "unsupported_state_version",
            CLUSTER_STATE_FILE,
            format!("{error}. Use a compatible build to settle the outstanding deployment."),
        )
    })?;
    Ok(())
}

/// The caller supplies the bounded bytes from the same GET as the CAS
/// token. Check the outer locator before examining any child. The duplicate
/// check also covers map keys such as graph IDs that Serde would overwrite.
pub(crate) fn probe_ledger(text: &str, purpose: Purpose) -> Result<FormatVersion, Diagnostic> {
    let header: LedgerHeader = header(text).map_err(invalid)?;
    let admitted = ledger(purpose, header.version)?;
    if header.outstanding.is_some() {
        let value = omnigraph::loader::parse_unique_json(text)
            .map_err(|error| invalid(error.to_string()))?;
        // A derived Serde struct also accepts a positional array. Every parent
        // on a locator path must be an object, or a child could evade the probe.
        let pending = value["outstanding"]
            .as_object()
            .ok_or_else(|| invalid("expected an outstanding deployment object".into()))?;
        if let Some(auth) = pending.get("authorization") {
            check_child(auth, &deployment_authorization::FORMAT, AUTHORIZE)?;
        }
        if let Some(graphs) = pending.get("graphs") {
            let graphs = graphs
                .as_object()
                .ok_or_else(|| invalid("expected a deployment graph map".into()))?;
            for entry in graphs.values() {
                let entry = entry
                    .as_object()
                    .ok_or_else(|| invalid("expected a graph deployment object".into()))?;
                for (field, format, purpose) in [
                    ("create", &prepared_create::FORMAT, Purpose("validate")),
                    (
                        "intent",
                        &prepared_schema_apply::FORMAT,
                        Purpose("validate"),
                    ),
                    (
                        "settlement",
                        &prepared_schema_settlement::FORMAT,
                        Purpose("inspect"),
                    ),
                ] {
                    if let Some(child) = entry.get(field).filter(|item| !item.is_null()) {
                        check_child(child, format, purpose)?;
                    }
                }
            }
        }
    }
    Ok(admitted)
}

/// The public artifacts are also read directly by Serde callers outside the
/// cluster crate. Use Serde's remote derive on Self to keep the strict codec
/// and the order of the serialized fields in the original declaration.
macro_rules! issued_json {
    ($ty:ty, $format:expr, $read:literal, $write:literal) => {
        impl<'de> serde::Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                use serde::de::Error;
                let value = omnigraph::loader::deserialize_unique_json(d)?;
                let found = $crate::gate::number(&value, "version").map_err(D::Error::custom)?;
                $format
                    .admit(omnigraph_formats::Purpose($read), found)
                    .map_err(|error| {
                        D::Error::custom(format!("{error}. Use a compatible build."))
                    })?;
                Self::deserialize(value).map_err(D::Error::custom)
            }
        }

        impl serde::Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                $format
                    .select(omnigraph_formats::Purpose($write), self.version.into())
                    .map_err(serde::ser::Error::custom)?;
                Self::serialize(self, s)
            }
        }
    };
}
pub(crate) use issued_json;
