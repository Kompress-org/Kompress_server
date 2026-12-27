use super::{super::received, current::Current, provider_failed};
use crate::{db::DatabaseContext, modules::xml};
use common::proto::kompress::einvoicing::{self as api, add_sandbox_invoice_request::Source};
use tonic::Status;

fn sandbox_only() -> Status {
    Status::failed_precondition("Use a sandbox account to add test invoices.")
}

fn document(input: &str, limit: usize) -> Result<(), Status> {
    if input.len() > limit {
        return Err(Status::invalid_argument("Choose a UBL file up to 5 MB."));
    }
    let root = xml::parse(input)
        .map_err(|_| Status::invalid_argument("Choose a readable UBL XML file."))?;
    // Deliberately skip billing rules. Testing a rejected import is useful.
    match (root.name.local.as_str(), root.name.namespace.as_deref()) {
        ("Invoice", Some(received::INVOICE)) | ("CreditNote", Some(received::CREDIT_NOTE)) => {
            Ok(())
        }
        _ => Err(Status::invalid_argument(
            "Choose a UBL invoice or credit note.",
        )),
    }
}

pub(in crate::modules::einvoicing) async fn add(
    db: &DatabaseContext,
    role: &str,
    input: &api::AddSandboxInvoiceRequest,
) -> Result<api::SandboxReceipt, Status> {
    let current = Current::load(
        db,
        input.account.as_ref(),
        api::ProviderCapability::SandboxInbox,
    )
    .await?;
    let (provider, sandbox) = current.provider(db).await?;
    if sandbox != Some(true) {
        return Err(sandbox_only());
    }
    let issued;
    let xml = match input.source.as_ref() {
        Some(Source::Xml(xml)) => xml,
        Some(Source::IssuedRecord(id)) if *id > 0 => {
            issued = current.issued(db, role, *id).await?;
            &issued
        }
        _ => {
            return Err(Status::invalid_argument(
                "Select a file or enter an issued record number.",
            ));
        }
    };
    document(
        xml,
        provider
            .capabilities()
            .document_limits
            .ok_or_else(sandbox_only)?
            .bytes,
    )?;
    let result = provider.inject(&current.channel.participant_id, xml).await.map_err(|error| {
        use digital_postman::FailureKind;
        match error.http_status {
            400 | 413 => Status::invalid_argument(
                "Choose a UBL invoice or credit note up to 5 MB. Check the supplier’s electronic address.",
            ),
            429 => {
                let mut error = error;
                error.message = format!("A sandbox accepts up to 500 test documents per day. ({})", error.message);
                super::super::provider_status(error)
            }
            _ if error.kind == FailureKind::Configuration => sandbox_only(),
            _ if matches!(error.kind, FailureKind::Unavailable | FailureKind::InvalidResponse) => {
                let mut error = error;
                error.message = format!("The postman did not confirm the test. Choose Receive now before trying again. ({})", error.message);
                super::super::provider_status(error)
            }
            _ => provider_failed(error),
        }
    })?;
    Ok(api::SandboxReceipt {
        provider_document_id: result.id.to_string(),
        message_id: result.message_id,
    })
}

#[test]
fn sandbox_accepts_both_ubl_roots_without_billing_validation() {
    for (root, ns) in [
        ("Invoice", received::INVOICE),
        ("CreditNote", received::CREDIT_NOTE),
    ] {
        let xml = format!(r#"<{root} xmlns="{ns}"/>"#);
        assert!(document(&xml, xml.len()).is_ok());
        assert!(document(&xml, xml.len() - 1).is_err());
    }
    assert!(document("<Invoice/>", 100).is_err());
}
