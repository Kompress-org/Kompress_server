use common::text_template::TextTemplateError;
use serde_json::Value;
use tonic::{Code, Status};

pub use common::text_template::VERSION;

pub fn fields(source: &str) -> Result<Vec<String>, Status> {
    common::text_template::fields(source).map_err(to_status)
}

pub fn render(source: &str, data: &Value) -> Result<String, Status> {
    common::text_template::render(source, data).map_err(to_status)
}

fn to_status(error: TextTemplateError) -> Status {
    use crate::i18n::{status, status_args};
    let path = |path: String| [("v0", path)];
    match error {
        TextTemplateError::TemplateTooLarge => status(Code::InvalidArgument, "server-b293434de924"),
        TextTemplateError::NestedTooDeeply => status(Code::InvalidArgument, "server-09bc1fcc917c"),
        TextTemplateError::UnclosedPlaceholder => {
            status(Code::InvalidArgument, "server-21e8c5a2f931")
        }
        TextTemplateError::MismatchedClosingTag => {
            status(Code::InvalidArgument, "server-9e545554e19b")
        }
        TextTemplateError::UnclosedCollection => {
            status(Code::InvalidArgument, "server-dfa1195c5d9e")
        }
        TextTemplateError::ArrayInPath => status(Code::InvalidArgument, "server-ada782405d57"),
        TextTemplateError::InvalidPath(message) => Status::invalid_argument(message),
        TextTemplateError::InvalidWidth(spec) => {
            status_args(Code::InvalidArgument, "server-template-9baee0be9b3b", &[("v0", spec)])
        }
        TextTemplateError::FieldDoesNotFit { path, width } => status_args(
            Code::InvalidArgument,
            "server-template-field-does-not-fit",
            &[("field", path), ("width", width.to_string())],
        ),
        TextTemplateError::NoFields => status(Code::InvalidArgument, "server-b02ebb159f22"),
        TextTemplateError::DataNotObject => status(Code::InvalidArgument, "server-c30f064b81f6"),
        TextTemplateError::MissingField(field) => status_args(
            Code::InvalidArgument,
            "server-template-214d276982fe",
            &path(field),
        ),
        TextTemplateError::FieldNotScalar(field) => status_args(
            Code::InvalidArgument,
            "server-template-a3ff710c9e93",
            &path(field),
        ),
        TextTemplateError::CollectionNotArray(field) => status_args(
            Code::InvalidArgument,
            "server-template-2567fc6a1fab",
            &path(field),
        ),
        TextTemplateError::OutputTooLarge => status(Code::ResourceExhausted, "server-c9be6d2f36fc"),
        TextTemplateError::WorkLimitExceeded => {
            status(Code::ResourceExhausted, "server-cebeb3a4bcd3")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protected_width_error_names_the_field_without_exposing_its_value() {
        let data = serde_json::json!({"invoice": {"number": "ABC12345"}});
        let error = render("{{invoice.number:>6}}", &data).unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert!(error.message().contains("invoice.number"));
        assert!(error.message().contains("6"));
        assert!(!error.message().contains("ABC12345"));
    }
}
