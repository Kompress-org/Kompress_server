use std::collections::{HashMap, HashSet};

use common::proto::kompress::table_definition::ModuleDataExportId;
use tonic::Status;

use super::CapabilityRegistry;
use crate::capabilities::contracts::{DataExport, DataExportId};

pub(super) struct ExportRegistry {
    exports: HashMap<DataExportId, DataExport>,
    requests: HashMap<&'static str, Vec<DataExportId>>,
}

impl ExportRegistry {
    pub(super) fn installed(modules: &CapabilityRegistry) -> Result<Self, Status> {
        Self::new(
            modules
                .entries
                .iter()
                .map(|module| (module.id(), module.exposed_data(), module.requested_data())),
        )
    }

    fn new<'a>(
        declarations: impl IntoIterator<Item = (&'static str, &'a [DataExport], &'a [DataExportId])>,
    ) -> Result<Self, Status> {
        let mut exports = HashMap::new();
        let mut requests = HashMap::new();
        for (module, provided, requested) in declarations {
            if !valid_name(module) || requests.insert(module, requested.to_vec()).is_some() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-e5636bdfce61",
                ));
            }
            for export in provided {
                let id = export.id();
                if id.provider() != module || !valid_name(id.name()) || id.version() == 0 {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-df71e6be59da",
                    ));
                }
                if export.description().trim().is_empty() {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-1198e4202507",
                    ));
                }
                let mut languages = HashSet::new();
                for (language, text) in export.translations() {
                    if language.is_empty()
                        || !language
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                        || text.trim().is_empty()
                        || !languages.insert(*language)
                    {
                        return Err(crate::i18n::status(
                            tonic::Code::FailedPrecondition,
                            "server-cd85d32a2703",
                        ));
                    }
                }
                if exports.insert(id, *export).is_some() {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-3a8fab3561c8",
                    ));
                }
            }
        }
        for (module, requested) in &requests {
            let mut unique = HashSet::new();
            for id in requested {
                if id.provider() == *module || !exports.contains_key(id) || !unique.insert(*id) {
                    return Err(crate::i18n::status_args(
                        tonic::Code::FailedPrecondition,
                        "server-template-2c320046f2b5",
                        &[("v0", format!("{}", module))],
                    ));
                }
            }
        }
        Ok(Self { exports, requests })
    }

    pub(super) fn resolve(&self, id: &ModuleDataExportId) -> Result<DataExport, Status> {
        if !valid_name(&id.providing_module) || !valid_name(&id.name) || id.version == 0 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-384b25b9850d",
            ));
        }
        self.exports
            .values()
            .find(|export| {
                let registered = export.id();
                registered.provider() == id.providing_module
                    && registered.name() == id.name
                    && registered.version() == id.version
            })
            .copied()
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-9c5e4461501f"))
    }

    pub(super) fn get(&self, id: DataExportId) -> Result<DataExport, Status> {
        self.exports.get(&id).copied().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-6bfc5553de64")
        })
    }

    pub(super) fn requested_by(&self, module: &str, id: DataExportId) -> bool {
        self.requests
            .get(module)
            .is_some_and(|requests| requests.contains(&id))
    }
}

fn valid_name(name: &str) -> bool {
    name.len() <= 128
        && name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    const STOCK: DataExport = DataExport::new(
        DataExportId::new("inventory", "balances", 1),
        "Stock quantities",
        &[("sk", "Množstvá na sklade")],
    );
    const UPDATED_STOCK: DataExport = DataExport::new(
        DataExportId::new("inventory", "balances", 2),
        "Stock quantities and costs",
        &[],
    );
    const STAFF: DataExport = DataExport::new(
        DataExportId::new("staffing", "balances", 1),
        "Staff leave balances",
        &[],
    );

    #[test]
    fn discovers_unrelated_providers_and_keeps_provider_and_version_distinct() {
        let catalogue = ExportRegistry::new([
            (
                "inventory",
                [STOCK, UPDATED_STOCK].as_slice(),
                [].as_slice(),
            ),
            ("staffing", [STAFF].as_slice(), [].as_slice()),
            (
                "planning",
                [].as_slice(),
                [STOCK.id(), STAFF.id()].as_slice(),
            ),
        ])
        .unwrap();
        for export in [STOCK, UPDATED_STOCK, STAFF] {
            assert_eq!(
                catalogue.resolve(&export.id().to_proto()).unwrap().id(),
                export.id()
            );
        }
        assert!(catalogue.requested_by("planning", STOCK.id()));
        assert!(catalogue.requested_by("planning", STAFF.id()));
        assert!(!catalogue.requested_by("planning", UPDATED_STOCK.id()));
        assert!(!catalogue.requested_by("unregistered", STOCK.id()));
        let description = catalogue.get(STOCK.id()).unwrap().to_proto();
        assert_eq!(description.description, "Stock quantities");
        assert_eq!(description.translations["sk"], "Množstvá na sklade");
        assert_ne!(STOCK.id(), UPDATED_STOCK.id());
        assert_ne!(STOCK.id(), STAFF.id());
    }

    #[test]
    fn rejects_spoofed_duplicate_and_unregistered_declarations() {
        assert!(ExportRegistry::new([("staffing", [STOCK].as_slice(), [].as_slice())]).is_err());
        assert!(
            ExportRegistry::new([("inventory", [STOCK, STOCK].as_slice(), [].as_slice())]).is_err()
        );
        assert!(
            ExportRegistry::new([("planning", [].as_slice(), [STOCK.id()].as_slice())]).is_err()
        );
        assert!(
            ExportRegistry::new([
                ("inventory", [STOCK].as_slice(), [].as_slice()),
                (
                    "planning",
                    [].as_slice(),
                    [STOCK.id(), STOCK.id()].as_slice()
                ),
            ])
            .is_err()
        );
        assert!(
            ExportRegistry::new([("inventory", [STOCK].as_slice(), [STOCK.id()].as_slice())])
                .is_err()
        );
    }

    #[test]
    fn rejects_invalid_descriptions_identities_and_unknown_versions() {
        for invalid in [
            DataExport::new(DataExportId::new("inventory", "bad name", 1), "Stock", &[]),
            DataExport::new(DataExportId::new("inventory", "stock", 0), "Stock", &[]),
            DataExport::new(STOCK.id(), " ", &[]),
            DataExport::new(STOCK.id(), "Stock", &[("sk", "")]),
            DataExport::new(STOCK.id(), "Stock", &[("sk", "Sklad"), ("sk", "Sklad")]),
        ] {
            assert!(
                ExportRegistry::new([("inventory", [invalid].as_slice(), [].as_slice())]).is_err()
            );
        }
        let catalogue =
            ExportRegistry::new([("inventory", [STOCK].as_slice(), [].as_slice())]).unwrap();
        for invalid in [
            ModuleDataExportId {
                providing_module: "missing".into(),
                ..STOCK.id().to_proto()
            },
            ModuleDataExportId {
                name: "missing".into(),
                ..STOCK.id().to_proto()
            },
            ModuleDataExportId {
                version: 0,
                ..STOCK.id().to_proto()
            },
            UPDATED_STOCK.id().to_proto(),
        ] {
            assert!(catalogue.resolve(&invalid).is_err());
        }
    }
}
