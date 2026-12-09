use common::proto::kompress::table_definition::{ModuleDataExport, ModuleDataExportId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DataExportId {
    provider: &'static str,
    name: &'static str,
    version: u32,
}

impl DataExportId {
    pub(crate) const fn new(provider: &'static str, name: &'static str, version: u32) -> Self {
        Self {
            provider,
            name,
            version,
        }
    }

    pub(crate) const fn provider(self) -> &'static str {
        self.provider
    }

    pub(crate) const fn name(self) -> &'static str {
        self.name
    }

    pub(crate) const fn version(self) -> u32 {
        self.version
    }

    pub(crate) fn to_proto(self) -> ModuleDataExportId {
        ModuleDataExportId {
            providing_module: self.provider.to_string(),
            name: self.name.to_string(),
            version: self.version,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DataExport {
    id: DataExportId,
    description: &'static str,
    translations: &'static [(&'static str, &'static str)],
}

impl DataExport {
    pub(crate) const fn new(
        id: DataExportId,
        description: &'static str,
        translations: &'static [(&'static str, &'static str)],
    ) -> Self {
        Self {
            id,
            description,
            translations,
        }
    }

    pub(crate) const fn id(self) -> DataExportId {
        self.id
    }

    pub(crate) const fn description(self) -> &'static str {
        self.description
    }

    pub(crate) const fn translations(self) -> &'static [(&'static str, &'static str)] {
        self.translations
    }

    pub(crate) fn to_proto(self) -> ModuleDataExport {
        ModuleDataExport {
            id: Some(self.id.to_proto()),
            description: self.description.to_string(),
            translations: self
                .translations
                .iter()
                .map(|(language, text)| (language.to_string(), text.to_string()))
                .collect(),
        }
    }
}
