use fluent_templates::{LanguageIdentifier, Loader, langid, static_loader};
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
        status.metadata_mut().insert("kompress-message-key", value);
    }
    status
}

pub(crate) fn text(key: &str) -> String {
    LOCALES.lookup(&langid!("en"), key)
}

/// For text that leaves the server finished, such as a printed document.
/// Everything else is translated by the client from its key.
pub(crate) fn text_in(language: &LanguageIdentifier, key: &str) -> String {
    LOCALES.lookup(language, key)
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
    LOCALES.lookup_with_args(&langid!("en"), key, &values)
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

#[cfg(test)]
mod tests {
    use super::{text, text_args, text_in};
    use fluent_templates::langid;

    const EMAIL: &str = "server-4eaf1d802905";

    #[test]
    fn every_language_reads_both_of_its_files() {
        for (language, email, invoice) in [
            (langid!("en"), "Invalid email address", "Invoice"),
            (langid!("sk"), "Neplatná e-mailová adresa", "Faktúra"),
            (langid!("cs"), "Neplatná e-mailová adresa", "Faktura"),
            (langid!("hu"), "Érvénytelen e-mail-cím", "Számla"),
        ] {
            assert_eq!(text_in(&language, EMAIL), email);
            assert_eq!(text_in(&language, "standard-invoice"), invoice);
        }
    }

    #[test]
    fn a_region_uses_its_language_and_an_unknown_language_uses_english() {
        assert_eq!(text_in(&langid!("sk-SK"), EMAIL), "Neplatná e-mailová adresa");
        assert_eq!(text_in(&langid!("de"), EMAIL), "Invalid email address");
    }

    #[test]
    fn a_missing_key_is_named_in_the_text() {
        assert_eq!(text("server-no-such-key"), "Unknown localization key: \"server-no-such-key\"");
    }

    #[test]
    fn arguments_are_inserted_without_isolation_marks() {
        assert_eq!(
            text_args("server-template-0c44194e3368", &[("v0", "contact_email".to_string())]),
            "Invalid email address for 'contact_email'"
        );
    }
}
