//! UBL names shared by the inbox and the outbound checks.
//! The received tables and XML mappings belong to the preset.

pub(super) const INVOICE_MAPPING: &str = "Peppol invoice (received)";

pub(super) const INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
pub(super) const CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
pub(super) const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
pub(super) const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";

/// The supplier's number of a received document, shown in the inbox even
/// when the document could not be imported.
pub(super) fn number(xml: &str) -> Option<String> {
    let document = crate::modules::xml::parse(xml).ok()?;
    super::ubl::Node(&document).value("ID").ok().map(str::to_owned)
}
