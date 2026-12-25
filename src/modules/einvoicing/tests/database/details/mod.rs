//! Additional outgoing fields common to the ready-made UBL mappings.
use super::{node, repeat, xml_api};

mod adjustments;
mod attachments;
mod corrections;
mod payments;
mod products;
mod references;
mod rounding;

type Mapping = xml_api::XmlMapping;
type Node = xml_api::XmlMappingNode;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Document {
    Invoice,
    Credit,
    Correction,
}

impl Document {
    fn parent(self) -> &'static str {
        match self {
            Self::Invoice => "Invoice",
            Self::Credit => "Credit note",
            Self::Correction => "Correction",
        }
    }

    fn table(self, suffix: &str) -> String {
        match self {
            Self::Invoice => format!("einvoice_{suffix}"),
            Self::Credit => format!("einvoice_credit_note_{suffix}"),
            Self::Correction => format!("einvoice_correction_{suffix}"),
        }
    }
}

fn before(mapping: &mut Mapping, prefix: &str, nodes: impl IntoIterator<Item = Node>) {
    let at = mapping
        .nodes
        .iter()
        .position(|node| node.path.starts_with(prefix))
        .unwrap();
    mapping.nodes.splice(at..at, nodes);
}

fn outgoing(path: &str, table: &str, link: &str) -> Node {
    Node {
        direction: xml_api::XmlDirection::Export.into(),
        ..repeat(path, table, link)
    }
}

pub(super) fn extend(mut mapping: Mapping) -> Mapping {
    let doc = match mapping.table_name.as_str() {
        "einvoices" => Document::Invoice,
        "einvoice_credit_notes" => Document::Credit,
        "einvoice_corrections" => Document::Correction,
        other => panic!("unknown document table {other}"),
    };
    attachments::add(&mut mapping, doc);
    references::add(&mut mapping, doc);
    payments::add(&mut mapping, doc);
    before(&mut mapping, "cac:Delivery/", [
        node("cac:PayeeParty/cac:PartyIdentification/cbc:ID", "Payee identifier"),
        node("cac:PayeeParty/cac:PartyIdentification/cbc:ID/@schemeID", "Payee identifier scheme"),
        node("cac:PayeeParty/cac:PartyName/cbc:Name", "Payee name"),
        node("cac:PayeeParty/cac:PartyLegalEntity/cbc:CompanyID", "Payee registration ID"),
        node("cac:PayeeParty/cac:PartyLegalEntity/cbc:CompanyID/@schemeID", "Payee registration scheme"),
    ]);
    products::add(&mut mapping, doc);
    rounding::add(&mut mapping, doc);
    adjustments::add(&mut mapping, doc);
    if doc == Document::Correction {
        corrections::extend(&mut mapping);
    }
    mapping
}
