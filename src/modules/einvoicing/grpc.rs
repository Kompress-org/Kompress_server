use common::proto::kompress::einvoicing::{einvoicing_server::Einvoicing, *};
use jiff::civil::Date;
use prost::Message;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{answers, archive, local_validation, postman, presets, providers, received, service, storage};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::search::IndexCommand;
use crate::tables_data::grpc::{authorize_table_action, load_user_table_preferences};

// Binary metadata on PutChannel and ListChannels. Keep both ends of this contract together.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub(super) enum Change {
    Connect = 1,
    UseAgain = 2,
    Rename = 3,
    ChangeKey = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub(super) enum Waiting {
    Fetch = 1,
    SwitchAnyway = 2,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Selection {
    #[prost(enumeration = "Change", tag = "1")]
    pub change: i32,
    #[prost(int64, tag = "2")]
    pub target: i64,
    #[prost(int64, repeated, tag = "3")]
    pub expected: Vec<i64>,
    #[prost(enumeration = "Waiting", tag = "4")]
    pub waiting: i32,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Account {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(enumeration = "ProviderEnvironment", tag = "2")]
    pub environment: i32,
    #[prost(string, tag = "3")]
    pub first_document: String,
    #[prost(string, tag = "4")]
    pub until: String,
    #[prost(int64, optional, tag = "5")]
    pub sent: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    pub received: Option<i64>,
}

#[derive(Debug)]
pub struct EinvoicingService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: mpsc::Sender<IndexCommand>,
}

impl EinvoicingService {
    /// Formats are law shared by every profile, so only superadmins change them.
    async fn require_superadmin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if rbac::role_of(&self.db_pool, request).await? != rbac::SUPERADMIN {
            return Err(crate::i18n::status(
                tonic::Code::PermissionDenied,
                "server-0d6a8c3f9e71",
            ));
        }
        Ok(())
    }

    async fn authorize_document<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        channel: &str,
    ) -> Result<(Uuid, Date), Status> {
        let (_, channel) = service::load_channel(&self.db_pool, profile, channel).await?;
        let template = crate::modules::xml::service::template(&self.db_pool, profile, &channel.mapping).await?;
        let actor = authorize_table_action(
            &self.db_pool, request, profile, &template.scopes[0].table_name, action::UPDATE,
        ).await?;
        let mut tables = template.read_tables().into_iter().map(str::to_owned).collect::<std::collections::BTreeSet<_>>();
        for layout in &channel.layouts {
            let alternative = crate::modules::xml::service::template(&self.db_pool, profile, &layout.mapping).await?;
            tables.extend(alternative.read_tables().into_iter().map(str::to_owned));
        }
        for table in tables {
            authorize_table_action(&self.db_pool, request, profile, &table, action::READ).await?;
        }
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let today = jiff::Timestamp::now()
            .in_tz(&preferences.timezone)
            .map_err(crate::error::internal)?
            .date();
        Ok((actor, today))
    }

    /// Resolve the original source for an action on a historical delivery.
    async fn delivery_source<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        delivery_id: i64,
    ) -> Result<String, Status> {
        let role = rbac::role_of(&self.db_pool, request).await?;
        storage::delivery_sources(&self.db_pool, &role, profile, &[delivery_id]).await?
            .remove(&delivery_id)
            .ok_or_else(archive::delivery_not_found)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::PermissionDenied, "server-1888a4035671"))
    }

    async fn authorize_import<T>(
        &self,
        request: &Request<T>,
        profile: &str,
    ) -> Result<crate::modules::xml::Writer, Status> {
        let actor = self
            .authorize_inbox(request, profile, action::IMPORT)
            .await?;
        self.authorize_inbox(request, profile, action::READ).await?;
        let role = rbac::role_of(&self.db_pool, request).await?;
        for template in crate::modules::xml::service::templates_for(
            &self.db_pool, profile, received::INVOICE_MAPPING,
        ).await? {
            template.authorize_link_targets(&self.db_pool, &role).await?;
            for table in template.write_tables() {
                authorize_table_action(&self.db_pool, request, profile, table, action::IMPORT).await?;
            }
        }
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        Ok(crate::modules::xml::Writer { actor, timezone: preferences.timezone })
    }

    /// The inbox is its own table, apart from what the channel sends.
    async fn authorize_inbox<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        action: &str,
    ) -> Result<Uuid, Status> {
        authorize_table_action(
            &self.db_pool,
            request,
            profile,
            super::RECEIVED_TABLE,
            action,
        )
        .await
    }
}

#[tonic::async_trait]
impl Einvoicing for EinvoicingService {
    async fn get_local_validator_settings(
        &self,
        request: Request<GetLocalValidatorSettingsRequest>,
    ) -> Result<Response<LocalValidatorSettings>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::VALIDATION).await?;
        Ok(Response::new(local_validation::get_settings(&self.db_pool).await?))
    }

    async fn set_local_validator_settings(
        &self,
        request: Request<SetLocalValidatorSettingsRequest>,
    ) -> Result<Response<LocalValidatorSettings>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::VALIDATION).await?;
        Ok(Response::new(
            local_validation::save_settings(&self.db_pool, request.into_inner()).await?,
        ))
    }

    async fn test_local_validator(
        &self,
        request: Request<TestLocalValidatorRequest>,
    ) -> Result<Response<TestLocalValidatorResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::VALIDATION).await?;
        Ok(Response::new(
            local_validation::test_validator(&request.get_ref().id).await?,
        ))
    }

    async fn put_format(
        &self,
        request: Request<PutFormatRequest>,
    ) -> Result<Response<Format>, Status> {
        self.require_superadmin(&request).await?;
        let format = request.into_inner().format.unwrap_or_default();
        Ok(Response::new(
            service::put_format(&self.db_pool, format).await?,
        ))
    }

    async fn get_format(
        &self,
        request: Request<GetFormatRequest>,
    ) -> Result<Response<Format>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(
            service::get_format(&self.db_pool, &request.get_ref().name).await?,
        ))
    }

    async fn list_formats(
        &self,
        request: Request<ListFormatsRequest>,
    ) -> Result<Response<ListFormatsResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(ListFormatsResponse {
            formats: service::list_formats(&self.db_pool).await?,
        }))
    }

    async fn delete_format(
        &self,
        request: Request<DeleteFormatRequest>,
    ) -> Result<Response<DeleteFormatResponse>, Status> {
        self.require_superadmin(&request).await?;
        service::delete_format(&self.db_pool, &request.get_ref().name).await?;
        Ok(Response::new(DeleteFormatResponse {}))
    }

    async fn put_channel(
        &self,
        request: Request<PutChannelRequest>,
    ) -> Result<Response<Channel>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let meta = request.metadata().get_bin("kompress-selection-bin")
            .and_then(|value| value.to_bytes().ok())
            .and_then(|bytes| Selection::decode(bytes).ok())
            .ok_or_else(postman::changed)?;
        let channel = request.get_ref().channel.clone().ok_or_else(postman::changed)?;
        let selection = service::Selection::read(meta)?;
        if selection.change == Change::Rename {
            return Ok(Response::new(service::rename(&self.db_pool, &channel, &selection).await?));
        }
        let profile = channel.profile_name.clone();
        let authorize = async {
            let writer = self.authorize_import(&request, &profile).await?;
            Ok((&self.indexer_tx, writer))
        };
        let (saved, test) = service::connect_channel(&self.db_pool, channel, selection, authorize).await?;
        let mut response = Response::new(saved);
        let mut report = tonic::metadata::MetadataValue::from_bytes(&test.encode_to_vec());
        report.set_sensitive(true);
        response.metadata_mut().insert_bin("kompress-channel-test-bin", report);
        Ok(response)
    }

    async fn list_channels(
        &self,
        request: Request<ListChannelsRequest>,
    ) -> Result<Response<ListChannelsResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = &request.get_ref().profile_name;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = service::require_enabled(&mut tx, profile).await?;
        let history = role == rbac::SUPERADMIN && request.metadata().contains_key("kompress-postman-history");
        let accounts = storage::accounts(&mut tx, schema, history).await?;
        let mut response = Response::new(ListChannelsResponse::default());
        for (channel, account) in accounts {
            response.get_mut().channels.push(channel.to_proto(profile));
            response.metadata_mut().append_bin("kompress-account-bin",
                tonic::metadata::MetadataValue::from_bytes(&account.encode_to_vec()));
        }
        Ok(response)
    }

    async fn delete_channel(
        &self,
        request: Request<DeleteChannelRequest>,
    ) -> Result<Response<DeleteChannelResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.get_ref();
        service::delete_channel(&self.db_pool, &input.profile_name, &input.name).await?;
        Ok(Response::new(DeleteChannelResponse {}))
    }

    async fn check_document(
        &self,
        request: Request<CheckDocumentRequest>,
    ) -> Result<Response<CheckDocumentResponse>, Status> {
        let input = request.get_ref();
        let (actor, today) = self
            .authorize_document(&request, &input.profile_name, &input.channel)
            .await?;
        Ok(Response::new(
            service::check_document_for_role(
                &self.db_pool, input, Some(actor), today, &rbac::role_of(&self.db_pool, &request).await?,
            ).await?,
        ))
    }

    async fn send_document(
        &self,
        request: Request<SendDocumentRequest>,
    ) -> Result<Response<SendDocumentResponse>, Status> {
        let input = request.get_ref();
        let (actor, today) = self
            .authorize_document(&request, &input.profile_name, &input.channel)
            .await?;
        Ok(Response::new(
            service::send_document(&self.db_pool, input, Some(actor), today).await?,
        ))
    }

    async fn create_invoice_draft(
        &self,
        request: Request<CreateInvoiceDraftRequest>,
    ) -> Result<Response<InvoiceDraft>, Status> {
        let input = request.get_ref();
        self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        let actor = rbac::claims(&request)?.sub;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let draft = service::draft::create(&self.db_pool, input, actor, &role, &preferences, &self.indexer_tx).await?;
        Ok(Response::new(draft))
    }

    async fn list_deliveries(
        &self,
        request: Request<ListDeliveriesRequest>,
    ) -> Result<Response<ListDeliveriesResponse>, Status> {
        let input = request.get_ref();
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut before = request.metadata().get("kompress-before-delivery").map(|value| {
            value.to_str().ok().and_then(|id| id.parse::<i64>().ok()).filter(|id| *id > 0)
                .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-page"))
        }).transpose()?;
        const PAGE: usize = 50;
        let mut deliveries = Vec::new();
        // Page by visible deliveries. A row hidden by table permissions must
        // neither end the list prematurely nor become the public cursor.
        loop {
            let mut rows = service::delivery_page(
                &self.db_pool, &input.profile_name, &input.channel, input.record_id, before, (PAGE + 1) as i64,
            ).await?;
            let more = rows.len() > PAGE;
            before = rows.last().map(|delivery| delivery.id);
            let ids = rows.iter().map(|delivery| delivery.id).collect::<Vec<_>>();
            let visible = storage::delivery_sources(&self.db_pool, &role, &input.profile_name, &ids).await?;
            rows.retain(|delivery| matches!(visible.get(&delivery.id), Some(Some(_))));
            for delivery in rows.iter_mut().filter(|delivery| delivery.can_reconcile) {
                if let Some(Some(root)) = visible.get(&delivery.id) {
                    let object = rbac::table_object(&input.profile_name, root);
                    delivery.can_reconcile = !rbac::allowed_table_actions(&role, &object, false, &[action::UPDATE])?.is_empty();
                }
            }
            deliveries.extend(rows);
            if deliveries.len() > PAGE || !more {
                break;
            }
        }
        let mut response = Response::new(ListDeliveriesResponse::default());
        if deliveries.len() > PAGE {
            let cursor = deliveries[PAGE - 1].id.to_string().parse().map_err(crate::error::internal)?;
            response.metadata_mut().insert("kompress-next-delivery", cursor);
            deliveries.truncate(PAGE);
        }
        response.get_mut().deliveries = deliveries;
        Ok(response)
    }

    async fn add_sandbox_invoice(
        &self, request: Request<AddSandboxInvoiceRequest>,
    ) -> Result<Response<SandboxReceipt>, Status> {
        let input = request.get_ref();
        let role = rbac::role_of(&self.db_pool, &request).await?;
        if !rbac::may_manage_area(&role, rbac::area::TABLE)? {
            let profile = &input.account.as_ref().ok_or_else(postman::changed)?.profile_name;
            self.authorize_inbox(&request, profile, action::IMPORT).await?;
            self.authorize_inbox(&request, profile, action::READ).await?;
        }
        Ok(Response::new(postman::sandbox::add(&self.db_pool, &role, input).await?))
    }

    async fn get_account_page(
        &self, request: Request<GetAccountPageRequest>,
    ) -> Result<Response<AccountPage>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(postman::account::page(&self.db_pool, &role, request.get_ref()).await?))
    }

    async fn set_notify_threshold(
        &self, request: Request<SetNotifyThresholdRequest>,
    ) -> Result<Response<ThresholdSaved>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        postman::account::set_threshold(&self.db_pool, request.get_ref()).await?;
        Ok(Response::new(ThresholdSaved {}))
    }

    async fn lookup_participant(
        &self, request: Request<LookupParticipantRequest>,
    ) -> Result<Response<Participant>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.get_ref();
        let account = input.account.as_ref().ok_or_else(postman::changed)?;
        self.authorize_document(&request, &account.profile_name, &account.channel).await?;
        Ok(Response::new(postman::current::lookup(&self.db_pool, &role, input).await?))
    }

    async fn get_download_history(
        &self, request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<DownloadHistory>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        Ok(Response::new(postman::pdf::downloads(&self.db_pool, input).await?))
    }

    async fn get_invoice_pdf(
        &self, request: Request<GetInvoicePdfRequest>,
    ) -> Result<Response<InvoicePdf>, Status> {
        use get_invoice_pdf_request::Document;
        let input = request.get_ref();
        match input.document.ok_or_else(postman::changed)? {
            Document::InboxId(_) => {
                self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
            }
            Document::DeliveryId(id) => {
                self.delivery_source(&request, &input.profile_name, id).await?;
            }
        }
        Ok(Response::new(postman::pdf::get(&self.db_pool, input).await?))
    }

    async fn get_delivery_evidence(
        &self,
        request: Request<GetDeliveryEvidenceRequest>,
    ) -> Result<Response<DeliveryEvidence>, Status> {
        let input = request.get_ref();
        self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        Ok(Response::new(postman::evidence(&self.db_pool, input).await?))
    }

    async fn reconcile_delivery(
        &self,
        request: Request<ReconcileDeliveryRequest>,
    ) -> Result<Response<Delivery>, Status> {
        let input = request.get_ref();
        let table = self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        let actor = authorize_table_action(
            &self.db_pool, &request, &input.profile_name, &table, action::UPDATE,
        ).await?;
        Ok(Response::new(service::reconcile_delivery(&self.db_pool, input, actor).await?))
    }

    async fn test_channel(
        &self,
        request: Request<TestChannelRequest>,
    ) -> Result<Response<TestChannelResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.get_ref();
        Ok(Response::new(
            service::test_channel(&self.db_pool, &input.profile_name, &input.channel).await?,
        ))
    }

    /// Receiving keeps each original in the inbox and imports it into the received tables.
    async fn receive_documents(
        &self,
        request: Request<ReceiveDocumentsRequest>,
    ) -> Result<Response<ReceiveDocumentsResponse>, Status> {
        let input = request.get_ref();
        let writer = self.authorize_import(&request, &input.profile_name).await?;
        let mut result = service::receive_documents(&self.db_pool, &self.indexer_tx, &writer, input).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        storage::report_links(&self.db_pool, &role, &mut result.documents).await?;
        Ok(Response::new(result))
    }

    async fn get_invoice_answers(
        &self,
        request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<InvoiceAnswers>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        let may_answer = match self.authorize_inbox(&request, &input.profile_name, action::IMPORT).await {
            Ok(_) => true,
            Err(status) if status.code() == tonic::Code::PermissionDenied => false,
            Err(status) => return Err(status),
        };
        Ok(Response::new(answers::open(&self.db_pool, input, may_answer, None).await?))
    }

    async fn send_invoice_answer(
        &self,
        request: Request<SendInvoiceAnswerRequest>,
    ) -> Result<Response<InvoiceAnswers>, Status> {
        let input = request.get_ref();
        let document = input.document.as_ref().ok_or_else(answers::invalid)?;
        self.authorize_inbox(&request, &document.profile_name, action::READ).await?;
        let actor = self.authorize_inbox(&request, &document.profile_name, action::IMPORT).await?;
        let confirmed = answers::Confirmation::read(input, actor)?;
        Ok(Response::new(answers::open(&self.db_pool, document, true, Some(confirmed)).await?))
    }

    async fn resolve_invoice_answer(
        &self,
        request: Request<ResolveInvoiceAnswerRequest>,
    ) -> Result<Response<InvoiceAnswers>, Status> {
        let input = request.get_ref();
        let document = input.document.as_ref().ok_or_else(answers::invalid)?;
        self.authorize_inbox(&request, &document.profile_name, action::READ).await?;
        let actor = self.authorize_inbox(&request, &document.profile_name, action::IMPORT).await?;
        Ok(Response::new(answers::resolve(&self.db_pool, input, actor).await?))
    }

    async fn import_received_again(
        &self,
        request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        let writer = self.authorize_import(&request, &input.profile_name).await?;
        let mut document = postman::inbox::import_again(&self.db_pool, &self.indexer_tx, &writer, input).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        storage::report_links(&self.db_pool, &role, std::slice::from_mut(&mut document)).await?;
        Ok(Response::new(document))
    }

    async fn list_received_documents(
        &self,
        request: Request<ListReceivedDocumentsRequest>,
    ) -> Result<Response<ListReceivedDocumentsResponse>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut page = service::list_received(&self.db_pool, input).await?;
        storage::report_links(&self.db_pool, &role, &mut page.documents).await?;
        Ok(Response::new(page))
    }

    async fn get_received_document(
        &self,
        request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<GetReceivedDocumentResponse>, Status> {
        let input = request.get_ref();
        if let Some(source) = request.metadata().get("kompress-delivery-xml") {
            if source != "1" {
                return Err(postman::changed());
            }
            self.delivery_source(&request, &input.profile_name, input.id).await?;
            let xml = service::delivery_xml(&self.db_pool, input).await?;
            return Ok(Response::new(GetReceivedDocumentResponse { xml, ..Default::default() }));
        }
        self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut result = service::get_received(&self.db_pool, input).await?;
        storage::report_links(&self.db_pool, &role, result.document.as_mut_slice()).await?;
        Ok(Response::new(result))
    }

    async fn list_providers(
        &self,
        request: Request<ListProvidersRequest>,
    ) -> Result<Response<ListProvidersResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(ListProvidersResponse {
            providers: providers::all(),
        }))
    }

    async fn list_presets(
        &self,
        request: Request<ListPresetsRequest>,
    ) -> Result<Response<ListPresetsResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(ListPresetsResponse {
            presets: presets::all(),
        }))
    }
}
