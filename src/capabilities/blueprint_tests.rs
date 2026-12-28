use super::*;
use common::blueprint::BlueprintSettings;
use serde_json::Value;

#[test]
fn selected_blueprint_providers_reject_unknown_or_disabled_settings() {
    let empty = crate::capabilities::registry().selected(&[]).unwrap();
    empty
        .validate_profile_blueprint(&BlueprintSettings::new())
        .unwrap();
    let settings =
        BlueprintSettings::from([("accounting_currency".into(), Value::String("EUR".into()))]);
    assert_eq!(
        empty
            .validate_profile_blueprint(&settings)
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    let accounting = crate::capabilities::registry()
        .selected(&["accounting".into()])
        .unwrap();
    accounting.validate_profile_blueprint(&settings).unwrap();
    let mut unknown = settings.clone();
    unknown.insert("unknown".into(), Value::Null);
    assert!(accounting.validate_profile_blueprint(&unknown).is_err());
    assert!(
        crate::capabilities::registry()
            .selected(&["exchange_rates".into()])
            .unwrap()
            .validate_profile_blueprint(&settings)
            .is_err()
    );
}

#[test]
fn blueprint_normalization_preserves_absent_modules_and_validates_present_settings() {
    crate::app::install_exchange_rate_sources().unwrap();
    let registry = crate::capabilities::registry();
    let mut settings = BlueprintSettings::new();
    registry.normalize_profile_blueprint(&mut settings).unwrap();
    assert!(settings.is_empty());

    settings.insert("accounting_currency".into(), Value::String("EUR".into()));
    registry.normalize_profile_blueprint(&mut settings).unwrap();
    assert_eq!(settings.len(), 1);
    assert_eq!(settings["accounting_currency"], "EUR");

    settings.insert("enabled_rate_sources".into(), serde_json::json!(["ecb"]));
    assert_eq!(
        registry
            .normalize_profile_blueprint(&mut settings)
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    settings.insert("foreign_currency_sources".into(), serde_json::json!([]));
    settings.insert("foreign_currency_defaults".into(), serde_json::json!([]));
    registry.normalize_profile_blueprint(&mut settings).unwrap();
    assert_eq!(settings.len(), 4);
}

#[test]
fn builtin_blueprint_owners_are_unambiguous() {
    let registry = crate::capabilities::registry();
    registry.validate_profile_blueprint_owners().unwrap();
    let duplicate = CapabilityRegistry::new(vec![registry.entries[0], registry.entries[0]]);
    assert!(duplicate.validate_profile_blueprint_owners().is_err());
}
