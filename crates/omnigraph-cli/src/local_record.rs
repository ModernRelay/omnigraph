//! The same bounded bytes are probed and decoded. Never put credential
//! contents or a serde error containing them in an operator diagnostic.

use omnigraph_formats::{Format, Purpose};
use serde::Deserialize;

#[derive(Deserialize)]
pub(crate) struct Header {
    pub version: u32,
}

#[derive(Deserialize)]
struct AcceptedHeader {
    request: Header,
}

pub(crate) fn check(
    bytes: &[u8],
    format: &'static Format,
    purpose: &'static str,
) -> Result<(), String> {
    let malformed = || {
        format!(
            "Missing or malformed {} format version. Restore a valid record.",
            format.id
        )
    };
    if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(malformed());
    }
    let h: Header = serde_json::from_slice(bytes).map_err(|_| malformed())?;
    format
        .admit(Purpose(purpose), h.version)
        .map_err(|e| format!("{e}. Use a compatible Omnigraph build."))?;
    Ok(())
}

pub(crate) enum Records {
    One(&'static Format),
    List(&'static Format),
    AcceptedRequests,
}

impl Records {
    pub(crate) fn check(
        &self,
        bytes: &[u8],
        purpose: &'static str,
        writing: bool,
    ) -> std::io::Result<()> {
        let check = |format: &'static Format, header: Header| {
            let purpose = Purpose(purpose);
            if writing {
                format.select(purpose, header.version).map(|_| ())
            } else {
                format.admit(purpose, header.version).map(|_| ())
            }
            .map_err(std::io::Error::other)
        };
        match self {
            Self::One(format) => check(format, serde_json::from_slice(bytes)?),
            Self::List(format) => serde_json::from_slice::<Vec<Header>>(bytes)?
                .into_iter()
                .try_for_each(|h| check(format, h)),
            Self::AcceptedRequests => serde_json::from_slice::<Vec<AcceptedHeader>>(bytes)?
                .into_iter()
                .try_for_each(|h| check(&omnigraph_formats::cli::lifecycle::FORMAT, h.request)),
        }
    }
}

#[cfg(test)]
#[path = "../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;

#[cfg(test)]
pub(crate) fn sample(
    id: &str,
    version: u32,
    bytes: &[u8],
    input: &str,
    expected: &str,
    varying: &str,
) -> Vec<u8> {
    let original = specimen::specimen(
        id,
        version,
        "body.json",
        bytes,
        specimen::Description {
            writer: "a2988bcf7c3ec488bfcbd38c5619ae2d7dbdcdef",
            input,
            expected,
            varying,
        },
    );
    if varying == "none" {
        assert_eq!(bytes, original, "{id} writer changed");
    }
    original
}

/// Restore the immutable capture before reopening the temporary operator home.
#[cfg(test)]
pub(crate) fn restore_file(
    path: &std::path::Path,
    id: &str,
    version: u32,
    input: &str,
    expected: &str,
) {
    let original = sample(
        id,
        version,
        &std::fs::read(path).unwrap(),
        input,
        expected,
        "none",
    );
    std::fs::write(path, original).unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use omnigraph_formats::cli::session;

    #[test]
    fn credentials_refuse_future_versions_without_echoing_the_body() {
        let err = check(
            br#"{"access_token":"secret","version":17}"#,
            &session::FORMAT,
            "restore",
        )
        .unwrap_err();
        assert!(err.contains("cli.session version 17") && err.contains("reads 2"));
        assert!(!err.contains("secret"));
        for invalid in [
            r#"{"version":2,"version":17}"#,
            r#"{"version":"secret"}"#,
            "[2]",
        ] {
            let err = check(invalid.as_bytes(), &session::FORMAT, "restore").unwrap_err();
            assert!(err.contains("malformed") && !err.contains("secret"));
        }
    }
}
