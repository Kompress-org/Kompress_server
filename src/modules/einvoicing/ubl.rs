//! Read UBL fields and identify documents that require a digital postman.

use tonic::Status;

use super::protocol::Protocol;
use super::received::CBC;
use crate::modules::xml::{XmlElement, invalid_document};

#[derive(Clone, Copy)]
pub(super) struct Node<'a>(pub(super) &'a XmlElement);

impl<'a> Node<'a> {
    pub(super) fn children(
        self,
        ns: &'static str,
        name: &'static str,
    ) -> impl Iterator<Item = Self> {
        self.0.children.iter().filter_map(move |child| {
            (child.name.namespace.as_deref() == Some(ns) && child.name.local == name)
                .then_some(Self(child))
        })
    }

    fn optional(self, ns: &'static str, name: &'static str) -> Result<Option<Self>, Status> {
        let mut children = self.children(ns, name);
        let first = children.next();
        if children.next().is_some() {
            return Err(invalid_document(format!("duplicate {name}")));
        }
        Ok(first)
    }

    pub(super) fn one(self, ns: &'static str, name: &'static str) -> Result<Self, Status> {
        self.optional(ns, name)?
            .ok_or_else(|| invalid_document(format!("missing {name}")))
    }

    pub(super) fn text(self) -> Result<&'a str, Status> {
        let text = self.0.text.trim();
        if self.0.has_element_children() || text.is_empty() {
            return Err(invalid_document(format!(
                "invalid text in {}",
                self.0.name.local
            )));
        }
        Ok(text)
    }

    pub(super) fn value(self, name: &'static str) -> Result<&'a str, Status> {
        self.one(CBC, name)?.text()
    }
}

fn claims_billing(document: &XmlElement) -> bool {
    const BILLING: &str =
        "urn:cen.eu:en16931:2017#compliant#urn:fdc:peppol.eu:2017:poacc:billing:3.0";
    const PROFILE: &str = "urn:fdc:peppol.eu:2017:poacc:billing:";
    let node = Node(document);
    node.children(CBC, "CustomizationID")
        .any(|id| id.0.text.trim().starts_with(BILLING))
        || node
            .children(CBC, "ProfileID")
            .any(|id| id.0.text.trim().starts_with(PROFILE))
}

pub(super) fn requires_provider(document: &XmlElement, protocol: Protocol) -> bool {
    protocol.postman().is_some() || claims_billing(document)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::einvoicing::tests::database::EXPECTED;
    use crate::modules::xml;

    #[test]
    fn billing_identifiers_and_postman_channels_require_a_provider() {
        let extension = EXPECTED.replace("billing:3.0", "billing:3.0#conformant#example");
        assert!(requires_provider(
            &xml::parse(&extension).unwrap(),
            Protocol::HttpPost
        ));
        let changed = EXPECTED.replace("billing:3.0", "other");
        assert!(requires_provider(
            &xml::parse(&changed).unwrap(),
            Protocol::HttpPost
        ));
        let other = xml::parse(&changed.replace("billing:01:1.0", "other")).unwrap();
        assert!(!requires_provider(&other, Protocol::HttpPost));
        assert!(requires_provider(&other, Protocol::SapiSk));
        assert!(!requires_provider(
            &xml::parse("<Invoice/>").unwrap(),
            Protocol::HttpPost
        ));
    }
}
