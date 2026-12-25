use crate::capabilities::contracts::{Capability, TableGroup};

#[derive(Clone, Copy)]
pub(crate) struct ConnectTablesCapability;

impl Capability for ConnectTablesCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = ();

    fn id(&self) -> &'static str {
        super::ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Connect tables",
            &[
                ("sk", "Prepojenie tabuliek"),
                ("cs", "Propojení tabulek"),
                ("hu", "Táblák összekapcsolása"),
            ],
        )
    }
}
