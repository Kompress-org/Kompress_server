pub mod carry_accounts;
pub mod accounting;
pub mod carry_manual;
pub mod bank_reconciliation;
pub mod companies;
pub mod company_directory;
pub mod companies_cz;
pub mod companies_sk;
pub mod connect_tables;
pub mod documents_text;
pub mod documents_typst;
pub mod einvoicing;
pub mod exchange_rates;
pub mod financial_reports_basic;
pub mod inventory_valuation;
pub mod legal_archive;
pub mod posting_templates;
pub mod pricing;
pub mod single_entry_accounting;
pub mod warehouse_dispatch;
pub mod xml;

pub mod sales;

/// Replaying a request cannot renew a revision or a review the user supplied.
pub(crate) fn stale_change(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::ROW_STALE_REASON),
    );
    status
}

#[cfg(feature = "custom_eshop")]
pub mod eshop;

#[cfg(not(feature = "custom_eshop"))]
pub mod eshop {
    use crate::capabilities::contracts::{Capability, TableGroup};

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

        fn id(&self) -> &'static str {
            "eshop"
        }

        fn table_group(&self) -> TableGroup {
            TableGroup::new(self.id(), "Eshop", &[])
        }
    }
}
