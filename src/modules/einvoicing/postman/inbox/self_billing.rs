use super::{Kind, Sender, belongs, routing, storage};
use crate::modules::einvoicing::presets::{SELF_BILLING, SELF_BILLING_PROCESS};
use crate::modules::einvoicing::received::{CAC, CBC, CREDIT_NOTE, INVOICE};
use crate::modules::xml::parse;
use jiff::Timestamp;
use serde_json::json;

const SELLER: &str = "0245:1000000000";
const BUYER: &str = "0245:2000000000";

fn claim(code: &str) -> storage::Claimed {
    let (element, namespace) = if code == "261" {
        ("CreditNote", CREDIT_NOTE)
    } else {
        ("Invoice", INVOICE)
    };
    let xml = format!(
        r#"<{element} xmlns="{namespace}" xmlns:a="{CAC}" xmlns:b="{CBC}">
        <b:CustomizationID>{SELF_BILLING}</b:CustomizationID>
        <b:ProfileID>{SELF_BILLING_PROCESS}</b:ProfileID>
        <b:ID>SB-42</b:ID>
        <b:{element}TypeCode>{code}</b:{element}TypeCode>
        <a:AccountingSupplierParty><a:Party><b:EndpointID schemeID="0245">1000000000</b:EndpointID></a:Party></a:AccountingSupplierParty>
        <a:AccountingCustomerParty><a:Party><b:EndpointID schemeID="0245">2000000000</b:EndpointID></a:Party></a:AccountingCustomerParty>
    </{element}>"#
    );
    storage::Claimed {
        provider_document_id: "42".into(),
        invoice_number: Some("SB-42".into()),
        metadata: json!({"senderParticipantId": BUYER, "receiverParticipantId": SELLER}),
        receiver: SELLER.into(),
        xml_sha256: crate::digest::sha256_hex(xml.as_bytes()),
        xml,
    }
}

#[test]
fn self_billing_matches_the_buyers_outbound_and_sellers_inbound_accounts() {
    for code in ["389", "527", "261"] {
        let mut received = claim(code);
        let doc = parse(&received.xml).unwrap();
        let route = routing::Metadata::for_sender(&doc, Timestamp::UNIX_EPOCH, BUYER).unwrap();
        assert_eq!(route.sender_participant_id, BUYER);
        assert_eq!(route.receiver_participant_id, SELLER);
        assert_eq!(route.process_id, SELF_BILLING_PROCESS);
        assert!(
            route
                .document_type_id
                .ends_with(&format!("##{SELF_BILLING}::2.1"))
        );
        let Err(mismatch) = routing::Metadata::for_sender(&doc, Timestamp::UNIX_EPOCH, SELLER) else { panic!() };
        assert_eq!(mismatch, crate::i18n::text_args("server-postman-route-sender", &[
            ("sender", BUYER.into()), ("account", SELLER.into()),
        ]));
        assert!(belongs(&received, Kind::SapiSk).is_ok());
        received.xml = received.xml.replace(SELF_BILLING, &format!("{SELF_BILLING}#extend#urn:test"));
        received.xml_sha256 = crate::digest::sha256_hex(received.xml.as_bytes());
        assert!(belongs(&received, Kind::SapiSk).is_ok());
        received.receiver = BUYER.into();
        assert_eq!(belongs(&received, Kind::SapiSk).unwrap_err(), crate::i18n::text_args("server-postman-route-recipient", &[
            ("recipient", SELLER.into()), ("account", BUYER.into()),
        ]));
        received.receiver = SELLER.into();
        received.metadata["senderParticipantId"] = SELLER.into();
        assert_eq!(belongs(&received, Kind::SapiSk).unwrap_err(), crate::i18n::text("server-postman-route-from"));
    }
}

#[test]
fn a_type_code_cannot_reverse_billing_or_override_a_mismatched_contract() {
    let mut received = claim("389");
    for broken in [
        received.xml.replace(">389<", ">380<"),
        received.xml.replace(SELF_BILLING, "other"),
        received.xml.replace(SELF_BILLING_PROCESS, "other"),
        received
            .xml
            .replace("<b:ProfileID>", "<b:ProfileID>x</b:ProfileID><b:ProfileID>"),
    ] {
        let doc = parse(&broken).unwrap();
        assert!(routing::participants(&doc).is_err());
    }
    received.xml = received.xml.replace("poacc:selfbilling:", "poacc:billing:");
    assert!(belongs(&received, Kind::SapiSk).is_err());
    let doc = parse(&received.xml).unwrap();
    assert_eq!(
        routing::participants(&doc).unwrap(),
        (SELLER.into(), BUYER.into())
    );
}

#[test]
fn ipostar_accepts_a_different_sender_but_never_a_different_recipient() {
    let mut received = claim("389");
    received.metadata["senderParticipantId"] = "0245:3000000000".into();
    assert_eq!(belongs(&received, Kind::Ipostar).unwrap(), Sender::Different);
    received.metadata["receiverParticipantId"] = BUYER.into();
    assert!(belongs(&received, Kind::Ipostar).is_err());
    received.metadata["receiverParticipantId"] = SELLER.into();
    received.receiver = BUYER.into();
    assert!(belongs(&received, Kind::Ipostar).is_err());
}
