pub mod accounting;
pub mod single_entry_accounting;
pub mod companies;
pub mod companies_sk_cz;
pub mod exchange_rates;
pub mod documents_typst;
pub mod documents_text;
pub mod financial_reports_basic;
pub mod pricing;
pub mod posting_templates;
pub mod inventory_valuation;
pub mod bank_reconciliation;

pub mod sales;

#[cfg(feature = "custom_eshop")]
pub mod eshop;

#[cfg(not(feature = "custom_eshop"))]
pub mod eshop {
    use crate::capabilities::contracts::Capability;

    #[derive(Clone, Copy)]
    pub(crate) struct EshopCapability;

    impl Capability for EshopCapability {
        type ValueBinding = ();
        type IndexProjection = ();
        type PublicProjection = ();
        type ProfileBlueprint = ();
        type DefinitionState = ();
        type WriteState = ();
        type WriteOutput = ();
        type RowOptions = ();

        fn id(&self) -> &'static str { "eshop" }
    }
}
