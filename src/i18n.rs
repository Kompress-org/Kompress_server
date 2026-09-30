use fluent_templates::{Loader, langid, static_loader};
use tonic::{Code, Status};

static_loader! {
    static LOCALES = {
        locales: "./locales",
        fallback_language: "en",
        customise: |bundle| bundle.set_use_isolating(false),
    };
}

pub(crate) fn status(code: Code, key: &'static str) -> Status {
    let mut status = Status::new(code, text(key));
    if let Ok(value) = key.parse() {
        status.metadata_mut().insert("komp-ac-message-key", value);
    }
    status
}

pub(crate) fn text(key: &str) -> String {
    LOCALES.lookup(&langid!("en"), key)
}

pub(crate) fn text_args(key: &str, args: &[(&str, String)]) -> String {
    let values = args.iter().map(|(name, value)| {
        (std::borrow::Cow::Owned((*name).to_owned()), fluent_templates::fluent_bundle::FluentValue::from(value.as_str()))
    }).collect();
    LOCALES.lookup_with_args(&langid!("en"), key, &values)
}
