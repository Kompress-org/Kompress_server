//! Whether the law asks for an eFaktúra, as far as the invoice itself says.

use common::proto::kompress::einvoicing::InvoiceSuggestion;

use crate::modules::einvoicing::{
    prepared,
    received::{CAC, CBC},
    ubl::Node,
};
use crate::modules::xml::XmlElement;

pub(in crate::modules::einvoicing) fn of(document: &XmlElement) -> InvoiceSuggestion {
    let root = Node(document);
    let role = prepared::recipient(root);
    let Ok(buyer) = root.one(CAC, role).and_then(|node| node.one(CAC, "Party")) else {
        return InvoiceSuggestion::BuyerIncomplete;
    };
    let country = buyer
        .one(CAC, "PostalAddress")
        .and_then(|address| address.one(CAC, "Country"))
        .and_then(|country| country.value("IdentificationCode"));
    let Ok(country) = country else {
        return InvoiceSuggestion::BuyerIncomplete;
    };
    if prepared::name(root, role).is_empty() {
        return InvoiceSuggestion::BuyerIncomplete;
    }
    if !country.eq_ignore_ascii_case("SK") {
        return InvoiceSuggestion::ForeignBuyer;
    }
    // IČO, IČ DPH, or the DIČ that serves as the electronic address.
    let company = buyer
        .one(CAC, "PartyLegalEntity")
        .and_then(|entity| entity.value("CompanyID"))
        .is_ok();
    let vat = buyer
        .children(CAC, "PartyTaxScheme")
        .any(|scheme| scheme.value("CompanyID").is_ok());
    let tax = buyer.children(CBC, "EndpointID").any(|address| {
        let scheme = address
            .0
            .attributes
            .iter()
            .find(|(name, _)| name.namespace.is_none() && name.local == "schemeID");
        scheme.is_some_and(|(_, scheme)| scheme == "0245") && address.text().is_ok()
    });
    if company || vat || tax {
        InvoiceSuggestion::SlovakBusiness
    } else {
        InvoiceSuggestion::SlovakPerson
    }
}

#[test]
fn the_buyer_alone_decides_the_suggestion() {
    use InvoiceSuggestion as S;
    let suggested = |party: &[&str]| {
        let party = party.concat();
        let xml = format!(
            r#"<Invoice xmlns:cac="{CAC}" xmlns:cbc="{CBC}"><cac:AccountingCustomerParty><cac:Party>{party}</cac:Party></cac:AccountingCustomerParty></Invoice>"#
        );
        of(&crate::modules::xml::parse(&xml).unwrap())
    };
    let country = |code: &str| {
        format!(
            "<cac:PostalAddress><cac:Country><cbc:IdentificationCode>{code}</cbc:IdentificationCode></cac:Country></cac:PostalAddress>"
        )
    };
    let entity = |id: &str| {
        format!(
            "<cac:PartyLegalEntity><cbc:RegistrationName>Ján Kupec</cbc:RegistrationName>{id}</cac:PartyLegalEntity>"
        )
    };
    let number = "<cbc:CompanyID>36012345</cbc:CompanyID>";
    let address = r#"<cbc:EndpointID schemeID="0245">2020123456</cbc:EndpointID>"#;
    let vat =
        "<cac:PartyTaxScheme><cbc:CompanyID>SK2020123456</cbc:CompanyID></cac:PartyTaxScheme>";
    assert_eq!(
        suggested(&[&country("SK"), &entity(number)]),
        S::SlovakBusiness
    );
    assert_eq!(
        suggested(&[address, &country("SK"), &entity("")]),
        S::SlovakBusiness
    );
    assert_eq!(
        suggested(&[&country("SK"), vat, &entity("")]),
        S::SlovakBusiness
    );
    assert_eq!(suggested(&[&country("SK"), &entity("")]), S::SlovakPerson);
    assert_eq!(
        suggested(&[&country("CZ"), &entity(number)]),
        S::ForeignBuyer
    );
    assert_eq!(suggested(&[&entity(number)]), S::BuyerIncomplete);
    assert_eq!(suggested(&[&country("SK")]), S::BuyerIncomplete);
}
