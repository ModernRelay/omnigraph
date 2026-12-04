use yaml_serde::Value;

use super::ConfigError;

/// The document as a YAML value. Anchors, aliases and tags refuse before the
/// text is parsed. The version is checked before any rule of version 1, so a
/// file of another version is refused for its version alone.
pub(super) fn parse(text: &str) -> Result<Value, ConfigError> {
    reject_yaml_extensions(text)?;
    let value: Value = yaml_serde::from_str(text)
        .map_err(|error| invalid(format!("invalid operator YAML: {error}")))?;
    let Some(mapping) = value.as_mapping() else {
        return Err(invalid("operator document must be a mapping".into()));
    };
    if mapping.contains_key(Value::String("target_config_version".into())) {
        return Err(invalid(
            "legacy target_config_version is unsupported; write a version: 1 operator document using docs/user/cli/targets.md#upgrade-from-the-old-format; there is no automatic importer".into(),
        ));
    }
    match mapping.get(Value::String("version".into())) {
        None => return Err(invalid("version: required".into())),
        Some(version) => match version.as_u64() {
            Some(found) if found == u64::from(crate::VERSION) => {}
            Some(found) => return Err(ConfigError::UnsupportedVersion { found }),
            None => return Err(invalid("version: must be an integer".into())),
        },
    }
    validate(&value, &mut Vec::new(), false)?;
    retired(mapping)?;
    Ok(value)
}

/// Fields earlier operator formats gave a meaning that version 1 dropped, by
/// where they sit: the document, each profile, each target. They are known
/// to this reader, not unknown, so they refuse rather than being ignored: a
/// file that still carries one means something version 1 cannot do, such as
/// an `operator.actor` its direct writes would no longer record.
const RETIRED: [(&str, &[&str]); 3] = [
    ("", &["operator", "connections", "servers"]),
    ("profiles", &["default_auth"]),
    ("targets", &["default_auth", "credential", "connection"]),
];

fn retired(document: &yaml_serde::Mapping) -> Result<(), ConfigError> {
    let refuse = |path: String| {
        invalid(format!(
            "{path}: retired before operator file version 1; rewrite it as \
             docs/user/cli/targets.md#upgrade-from-the-old-format describes"
        ))
    };
    for (section, fields) in RETIRED {
        if section.is_empty() {
            if let Some(field) = fields
                .iter()
                .find(|field| document.contains_key(Value::String(field.to_string())))
            {
                return Err(refuse((*field).to_owned()));
            }
            continue;
        }
        let Some(entries) = document
            .get(Value::String(section.to_owned()))
            .and_then(Value::as_mapping)
        else {
            continue;
        };
        for (name, entry) in entries {
            let Some(entry) = entry.as_mapping() else {
                continue;
            };
            if let Some(field) = fields
                .iter()
                .find(|field| entry.contains_key(Value::String(field.to_string())))
            {
                let name = name.as_str().unwrap_or_default();
                return Err(refuse(format!("{section}.{name}.{field}")));
            }
        }
    }
    Ok(())
}

fn invalid(message: String) -> ConfigError {
    ConfigError::Invalid(message)
}

fn reject_yaml_extensions(text: &str) -> Result<(), ConfigError> {
    use std::mem::MaybeUninit;

    use libyaml_rs as sys;

    let mut parser = MaybeUninit::<sys::yaml_parser_t>::uninit();
    unsafe {
        let parser = parser.as_mut_ptr();
        if sys::yaml_parser_initialize(parser).fail {
            return Err(invalid("could not initialize YAML scanner".into()));
        }
        sys::yaml_parser_set_input_string(parser, text.as_ptr(), text.len() as u64);
        let result = loop {
            let mut token = MaybeUninit::<sys::yaml_token_t>::uninit();
            if sys::yaml_parser_scan(parser, token.as_mut_ptr()).fail {
                break Err(invalid("invalid operator YAML token stream".into()));
            }
            let kind = (*token.as_ptr()).type_;
            sys::yaml_token_delete(token.as_mut_ptr());
            match kind {
                sys::YAML_TAG_TOKEN | sys::YAML_TAG_DIRECTIVE_TOKEN => {
                    break Err(invalid("YAML tags are forbidden".into()));
                }
                sys::YAML_ANCHOR_TOKEN | sys::YAML_ALIAS_TOKEN => {
                    break Err(invalid("YAML anchors and aliases are forbidden".into()));
                }
                sys::YAML_STREAM_END_TOKEN => break Ok(()),
                _ => {}
            }
        };
        sys::yaml_parser_delete(parser);
        result
    }
}

fn validate(value: &Value, path: &mut Vec<String>, parameter: bool) -> Result<(), ConfigError> {
    let location = path.join(".");
    let fail = |message: &str| invalid(format!("{location}: {message}"));
    match value {
        Value::Tagged(_) => return Err(fail("YAML tags are forbidden")),
        Value::Null if !parameter => {
            return Err(fail("null is allowed only inside alias parameter values"));
        }
        Value::Number(number) if number.as_f64().is_some_and(|n| !n.is_finite()) => {
            return Err(fail("non-finite numbers are not JSON-compatible"));
        }
        Value::Mapping(mapping) => {
            for (key, value) in mapping {
                let Some(key) = key.as_str() else {
                    return Err(fail("mapping keys must be strings"));
                };
                if key == "<<" {
                    return Err(fail("YAML merge keys are forbidden"));
                }
                let parameter_value =
                    parameter || (path.len() == 3 && path[0] == "aliases" && path[2] == "params");
                path.push(key.to_owned());
                validate(value, path, parameter_value)?;
                path.pop();
            }
        }
        Value::Sequence(values) => {
            for value in values {
                validate(value, path, parameter)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn anchors_and_aliases_are_rejected_without_rejecting_literal_text() {
        for text in [
            "version: 1\ndefaults: &defaults {}",
            "version: 1\ndefaults: &defaults {}\ntargets: *defaults",
            "version: 1\ndefaults: &defaults {}\ntargets: {<<: *defaults}",
        ] {
            assert!(super::parse(text).is_err(), "{text}");
        }
        assert!(super::parse("version: 1\ntext: '&anchor *alias !tag' # &comment").is_ok());
    }

    #[test]
    fn legacy_document_error_names_the_upgrade_guide() {
        let error = crate::read(
            "target_config_version: 1\n",
            std::path::Path::new("/operator"),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("target_config_version"));
        assert!(error.contains("docs/user/cli/targets.md#upgrade-from-the-old-format"));
        assert!(error.contains("no automatic importer"));
    }
}
