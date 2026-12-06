//! Which fields of an input a reading ignored.

use serde::Serialize;
use serde_json::Value;

/// The paths of the fields in `input` that `read` does not hold: each key of
/// an input object that the same object, serialized from what was read from
/// it, lacks. `read` is what deserializing `input` produced; a field the
/// reader knows is serialized whenever the input names it, so only the
/// fields the reader ignored are reported. A path joins keys with `.` and
/// gives an array element its index.
pub fn ignored_fields(input: &Value, read: &impl Serialize) -> Vec<String> {
    let mut found = Vec::new();
    match serde_json::to_value(read) {
        Ok(read) => walk(input, &read, &mut Vec::new(), &mut found),
        // What was read from a JSON value always serializes; were it not to,
        // nothing could be shown to have been kept.
        Err(_) => found.push(String::new()),
    }
    found
}

fn walk(input: &Value, read: &Value, path: &mut Vec<String>, found: &mut Vec<String>) {
    match (input, read) {
        (Value::Object(input), Value::Object(read)) => {
            for (key, value) in input {
                path.push(key.clone());
                match read.get(key) {
                    Some(kept) => walk(value, kept, path, found),
                    None => found.push(path.join(".")),
                }
                path.pop();
            }
        }
        (Value::Array(input), Value::Array(read)) => {
            for (index, (value, kept)) in input.iter().zip(read).enumerate() {
                path.push(index.to_string());
                walk(value, kept, path, found);
                path.pop();
            }
        }
        _ => {}
    }
}
