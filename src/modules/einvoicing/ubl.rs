//! Read UBL fields.

use common::iso_money::{IsoMoney, money_from_strings};
use tonic::Status;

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

    pub(super) fn money(self, name: &'static str, currency: &str) -> Option<IsoMoney> {
        let value = self.one(CBC, name).ok()?;
        let (_, code) = value.0.attributes.iter()
            .find(|(name, _)| name.namespace.is_none() && name.local == "currencyID")?;
        if code != currency {
            return None;
        }
        money_from_strings(code, value.text().ok()?).ok()
    }
}
