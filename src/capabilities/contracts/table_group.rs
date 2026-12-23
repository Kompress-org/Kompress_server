use common::proto::kompress::table_definition::ModuleTableGroup;

/// Heading a module's tables are listed under. Modules that belong together return the same one.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TableGroup {
    id: &'static str,
    title: &'static str,
    translations: &'static [(&'static str, &'static str)],
}

impl TableGroup {
    pub(crate) const fn new(
        id: &'static str,
        title: &'static str,
        translations: &'static [(&'static str, &'static str)],
    ) -> Self {
        Self {
            id,
            title,
            translations,
        }
    }

    pub(crate) fn to_proto(self) -> ModuleTableGroup {
        ModuleTableGroup {
            id: self.id.to_string(),
            title: self.title.to_string(),
            translations: self
                .translations
                .iter()
                .map(|(language, title)| (language.to_string(), title.to_string()))
                .collect(),
        }
    }
}
