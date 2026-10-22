use common::field_type::FieldType;
use prost_types::{Value, value::Kind};
use std::collections::HashMap;
use tonic::Status;

/// Checks every column whose logical type `recognize` accepts. An empty
/// string becomes null, null and absent values are left alone, any other
/// string goes to `check`, and a value that is not a string is rejected with
/// `not_string_key`. A whitespace-only string is not empty and is checked.
pub(crate) fn validate_string_values<T: Copy>(
    data: &mut HashMap<String, Value>,
    logical_types: &HashMap<String, FieldType>,
    recognize: impl Fn(&FieldType) -> Option<T>,
    check: impl Fn(T, &str, &str) -> Result<(), Status>,
    not_string_key: &'static str,
) -> Result<(), Status> {
    for (column_name, field_type) in logical_types {
        let Some(variant) = recognize(field_type) else {
            continue;
        };
        let Some(value) = data.get(column_name) else {
            continue;
        };

        match &value.kind {
            Some(Kind::StringValue(text)) if text.is_empty() => {
                data.insert(
                    column_name.clone(),
                    Value {
                        kind: Some(Kind::NullValue(0)),
                    },
                );
            }
            Some(Kind::StringValue(text)) => check(variant, column_name, text)?,
            Some(Kind::NullValue(_)) | None => {}
            _ => return Err(column_status(not_string_key, column_name)),
        }
    }

    Ok(())
}

/// An invalid-argument status whose message names the column.
pub(crate) fn column_status(key: &'static str, column_name: &str) -> Status {
    crate::i18n::status_args(
        tonic::Code::InvalidArgument,
        key,
        &[("v0", column_name.to_string())],
    )
}
