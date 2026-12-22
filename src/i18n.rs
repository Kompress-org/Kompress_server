use fluent_templates::{Loader, langid, static_loader};
use tonic::{Code, Status};

static_loader! {
    static LOCALES = {
        locales: "./locales",
        fallback_language: "en",
        customise: |bundle| bundle.set_use_isolating(false),
    };
}

tokio::task_local! {
    static LANGUAGE: fluent_templates::LanguageIdentifier;
}

/// Inline review findings travel as text, outside the status metadata.
pub(crate) async fn localized<T>(
    metadata: &tonic::metadata::MetadataMap,
    response: impl std::future::Future<Output = T>,
) -> T {
    let language = metadata.get("accept-language").and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(['-', '_', ',', ';']).next()).unwrap_or_default();
    let locale = match language.trim().to_ascii_lowercase().as_str() {
        "sk" => langid!("sk"),
        "cs" => langid!("cs"),
        "hu" => langid!("hu"),
        _ => langid!("en"),
    };
    LANGUAGE.scope(locale, response).await
}

fn language() -> fluent_templates::LanguageIdentifier {
    LANGUAGE.try_with(Clone::clone).unwrap_or_else(|_| langid!("en"))
}

pub(crate) fn status(code: Code, key: &'static str) -> Status {
    let mut status = Status::new(code, text(key));
    if let Ok(value) = key.parse() {
        status.metadata_mut().insert("kompress-message-key", value);
    }
    status
}

pub(crate) fn text(key: &str) -> String {
    LOCALES.lookup(&language(), key)
}

pub fn text_args(key: &str, args: &[(&str, String)]) -> String {
    let values = args
        .iter()
        .map(|(name, value)| {
            (
                std::borrow::Cow::Owned((*name).to_owned()),
                fluent_templates::fluent_bundle::FluentValue::from(value.as_str()),
            )
        })
        .collect();
    LOCALES.lookup_with_args(&language(), key, &values)
}

pub(crate) fn status_args(code: Code, key: &'static str, args: &[(&str, String)]) -> Status {
    let mut status = Status::new(code, text_args(key, args));
    let values: std::collections::BTreeMap<_, _> =
        args.iter().map(|(name, value)| (*name, value)).collect();
    if let (Ok(key), Ok(values)) = (key.parse(), serde_json::to_vec(&values)) {
        status.metadata_mut().insert("kompress-message-key", key);
        status.metadata_mut().insert_bin(
            "kompress-message-args-bin",
            tonic::metadata::MetadataValue::from_bytes(&values),
        );
    }
    status
}
