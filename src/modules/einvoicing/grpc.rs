use common::proto::kompress::einvoicing::{einvoicing_server::Einvoicing, *};
use jiff::civil::Date;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{answers, archive, checklist, local_validation, mapping, postman, presets, printed, providers, received, received_list, service, storage};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use crate::modules::connect_tables::Person;
use crate::search::IndexCommand;
use crate::tables_data::grpc::{authorize_table_action, load_user_table_preferences};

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
        self.authorize_layouts(request, profile, &channel, action::UPDATE).await
    }

    /// The same rights without a connected account. A correction only reads the original.
    async fn authorize_printing<T>(
        &self, request: &Request<T>, profile: &str, right: &'static str,
    ) -> Result<(Uuid, Date, String), Status> {
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = service::require_enabled(&mut tx, profile).await?;
        let channel = storage::setup(&mut tx, schema).await?;
        tx.rollback().await.map_err(crate::error::internal)?;
        let (actor, today) = self.authorize_layouts(request, profile, &channel, right).await?;
        Ok((actor, today, rbac::role_of(&self.db_pool, request).await?))
    }

    async fn authorize_layouts<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        channel: &storage::Channel,
        right: &'static str,
    ) -> Result<(Uuid, Date), Status> {
        let template = crate::modules::xml::service::template(&self.db_pool, profile, &channel.mapping).await?;
        let actor = authorize_table_action(
            &self.db_pool, request, profile, &template.scopes[0].table_name, right,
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

    /// Marking, creating and deciding need the right to import, like answering.
    /// Nothing else is changed by it, so a superadmin can do them too.
    async fn authorize_checklist<T>(
        &self,
        request: &Request<T>,
        input: Option<&ChecklistRequest>,
        action: &str,
    ) -> Result<Uuid, Status> {
        let document = input.and_then(|input| input.document.as_ref()).ok_or_else(postman::changed)?;
        let actor = self.authorize_inbox(request, &document.profile_name, action::READ).await?;
        if action != action::READ {
            self.authorize_inbox(request, &document.profile_name, action).await?;
        }
        Ok(actor)
    }

    /// The checklist as the person sees it now. `refused` says what tables did
    /// not take just before.
    async fn checklist<T>(
        &self,
        request: &Request<T>,
        input: Option<&ChecklistRequest>,
        refused: &std::collections::BTreeMap<(i64, i64), String>,
    ) -> Result<InvoiceChecklist, Status> {
        let input = input.ok_or_else(postman::changed)?;
        let role = rbac::role_of(&self.db_pool, request).await?;
        let actor = rbac::claims(request)?.sub;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let person = Person { role: &role, actor, preferences: &preferences };
        let mut checklist = checklist::read(&self.db_pool, &person, input, refused).await?;
        storage::report_links(&self.db_pool, &role, checklist.document.as_mut_slice()).await?;
        Ok(checklist)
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
    ) -> Result<Response<PutChannelResponse>, Status> {
        use put_channel_response::Outcome;
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.get_ref();
        let selection = service::Selection::read(input.selection.as_ref().ok_or_else(postman::changed)?)?;
        let channel = input.channel.as_ref().ok_or_else(postman::changed)?;
        let result = if selection.change == ChannelChange::Rename {
            service::rename(&self.db_pool, channel, &selection).await
                .map(|saved| Outcome::Saved(SavedChannel { channel: Some(saved), test: None }))
        } else {
            let authorize = async {
                let writer = self.authorize_import(&request, &channel.profile_name).await?;
                Ok((&self.indexer_tx, writer))
            };
            service::connect_channel(&self.db_pool, channel.clone(), selection, authorize).await
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(status) if status.code() == tonic::Code::FailedPrecondition => {
                Outcome::Rejected(ChannelRejected { reason: status.message().into() })
            }
            Err(status) => return Err(status),
        };
        Ok(Response::new(PutChannelResponse { outcome: Some(outcome) }))
    }

    async fn list_channels(
        &self,
        request: Request<ListChannelsRequest>,
    ) -> Result<Response<ListChannelsResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = &request.get_ref().profile_name;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = service::require_enabled(&mut tx, profile).await?;
        let mut entries = storage::accounts(&mut tx, schema, request.get_ref().include_history).await?;
        for (channel, account) in &mut entries {
            let features = channel.protocol.postman().capabilities();
            if !channel.disabled && features.credit {
                account.may_read_account = rbac::may_manage_area(&role, rbac::area::TABLE)?
                    || rbac::authorize_catalogue_read_on(&mut tx, &role, channel.table_id).await.is_ok();
            }
        }
        tx.rollback().await.map_err(crate::error::internal)?;
        let mut channels = Vec::with_capacity(entries.len());
        for (channel, mut account) in entries {
            if !channel.disabled && channel.protocol.postman().capabilities().participant_lookup {
                // Use the very same root update and layout read grants as LookupParticipant.
                account.may_lookup_participant = self.authorize_document(&request, profile, &channel.name).await.is_ok();
            }
            channels.push(ListedChannel { channel: Some(channel.to_proto(profile)), account: Some(account) });
        }
        Ok(Response::new(ListChannelsResponse { channels }))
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
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let template = printed::for_sending(&self.db_pool, &role, input).await?;
        // A person already chose Send. It finishes here even if their
        // program is closed or the connection to it breaks.
        let (db, input) = (self.db_pool.clone(), SendDocumentRequest { template, ..request.into_inner() });
        let sent = tokio::spawn(async move { service::send_document(&db, &input, Some(actor), today).await });
        let mut sent = sent.await.map_err(crate::error::internal)??;
        printed::complete(&self.db_pool, &role, sent.delivery.as_mut_slice()).await?;
        Ok(Response::new(sent))
    }

    async fn check_printed_invoice(
        &self,
        request: Request<CheckPrintedInvoiceRequest>,
    ) -> Result<Response<CheckPrintedInvoiceResponse>, Status> {
        let input = request.get_ref();
        let (actor, today, role) = self.authorize_printing(&request, &input.profile_name, action::UPDATE).await?;
        Ok(Response::new(printed::check(&self.db_pool, &role, actor, today, input).await?))
    }

    async fn issue_printed_invoice(
        &self,
        request: Request<IssuePrintedInvoiceRequest>,
    ) -> Result<Response<PrintedInvoice>, Status> {
        let input = request.get_ref();
        let (actor, today, role) = self.authorize_printing(&request, &input.profile_name, action::UPDATE).await?;
        Ok(Response::new(printed::issue(&self.db_pool, &role, actor, today, input).await?))
    }

    async fn list_printed_invoices(
        &self,
        request: Request<ListPrintedInvoicesRequest>,
    ) -> Result<Response<ListPrintedInvoicesResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(printed::page(&self.db_pool, &role, request.get_ref()).await?))
    }

    async fn create_invoice_draft(
        &self,
        request: Request<CreateInvoiceDraftRequest>,
    ) -> Result<Response<InvoiceDraft>, Status> {
        let input = request.get_ref();
        if input.record_id > 0 {
            self.authorize_printing(&request, &input.profile_name, action::READ).await?;
        } else {
            self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        }
        let actor = rbac::claims(&request)?.sub;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let draft = service::draft::create(&self.db_pool, input, actor, &role, &preferences, &self.indexer_tx).await?;
        Ok(Response::new(draft))
    }

    async fn list_prepared_invoices(
        &self,
        request: Request<ListPreparedInvoicesRequest>,
    ) -> Result<Response<ListPreparedInvoicesResponse>, Status> {
        let input = request.get_ref();
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(super::prepared::page(&self.db_pool, &role, input).await?))
    }

    async fn list_deliveries(
        &self,
        request: Request<ListDeliveriesRequest>,
    ) -> Result<Response<ListDeliveriesResponse>, Status> {
        let input = request.get_ref();
        let role = rbac::role_of(&self.db_pool, &request).await?;
        if input.before_id < 0 {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-page"));
        }
        storage::release_abandoned(&self.db_pool, &input.profile_name).await;
        let mut before = (input.before_id > 0).then_some(input.before_id);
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
        let next_before_id = if deliveries.len() > PAGE {
            deliveries.truncate(PAGE);
            deliveries[PAGE - 1].id
        } else {
            0
        };
        printed::complete(&self.db_pool, &role, &mut deliveries).await?;
        // Only a person who sees a sent invoice needs to know that it is not followed.
        let problem = if input.before_id == 0 && !deliveries.is_empty() {
            service::following_problem(&self.db_pool, &input.profile_name, &input.channel).await?
        } else {
            None
        };
        Ok(Response::new(ListDeliveriesResponse { deliveries, next_before_id, problem }))
    }

    async fn get_delivery_xml(
        &self,
        request: Request<GetDeliveryXmlRequest>,
    ) -> Result<Response<DeliveryXml>, Status> {
        let input = request.get_ref();
        self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        Ok(Response::new(DeliveryXml { xml: service::delivery_xml(&self.db_pool, input).await? }))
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
        let input = request.get_ref();
        let account = input.account.as_ref().ok_or_else(postman::changed)?;
        self.authorize_document(&request, &account.profile_name, &account.channel).await?;
        Ok(Response::new(postman::current::lookup(&self.db_pool, input).await?))
    }

    async fn get_received_envelope(
        &self, request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<ReceivedEnvelope>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        Ok(Response::new(postman::pdf::envelope(&self.db_pool, input).await?))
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
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut delivery = service::reconcile_delivery(&self.db_pool, input, actor).await?;
        printed::complete(&self.db_pool, &role, std::slice::from_mut(&mut delivery)).await?;
        Ok(Response::new(delivery))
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
        Ok(Response::new(answers::open(&self.db_pool, input, may_answer).await?))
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
        let actor = self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let timezone = load_user_table_preferences(&self.db_pool, actor).await?.timezone;
        let mut page = received_list::page(&self.db_pool, &timezone, input).await?;
        storage::report_links(&self.db_pool, &role, &mut page.documents).await?;
        Ok(Response::new(page))
    }

    async fn get_received_document(
        &self,
        request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<GetReceivedDocumentResponse>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut result = service::get_received(&self.db_pool, input).await?;
        storage::report_links(&self.db_pool, &role, result.document.as_mut_slice()).await?;
        Ok(Response::new(result))
    }

    async fn get_invoice_checklist(
        &self,
        request: Request<ChecklistRequest>,
    ) -> Result<Response<InvoiceChecklist>, Status> {
        let input = Some(request.get_ref());
        self.authorize_checklist(&request, input, action::READ).await?;
        Ok(Response::new(self.checklist(&request, input, &Default::default()).await?))
    }

    async fn get_invoice_mapping(
        &self,
        request: Request<InvoiceMappingRequest>,
    ) -> Result<Response<InvoiceMapping>, Status> {
        let input = request.get_ref();
        let actor = self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let person = Person { role: &role, actor, preferences: &preferences };
        Ok(Response::new(mapping::read(&self.db_pool, &person, input).await?))
    }

    async fn save_invoice_mapping(
        &self,
        request: Request<SaveInvoiceMappingRequest>,
    ) -> Result<Response<SaveInvoiceMappingResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.get_ref();
        let mapping = input.mapping.as_ref().ok_or_else(postman::changed)?;
        let actor = self.authorize_inbox(&request, &mapping.profile_name, action::READ).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let person = Person { role: &role, actor, preferences: &preferences };
        Ok(Response::new(mapping::save(&self.db_pool, &person, mapping, &input.changes).await?))
    }

    async fn set_checklist_item_needed(
        &self,
        request: Request<SetChecklistItemNeededRequest>,
    ) -> Result<Response<InvoiceChecklist>, Status> {
        let input = request.get_ref();
        let actor = self.authorize_checklist(&request, input.checklist.as_ref(), action::IMPORT).await?;
        checklist::set_needed(&self.db_pool, actor, input).await?;
        Ok(Response::new(self.checklist(&request, input.checklist.as_ref(), &Default::default()).await?))
    }

    async fn create_missing_records(
        &self,
        request: Request<ChecklistRequest>,
    ) -> Result<Response<CreateMissingRecordsResponse>, Status> {
        let input = request.get_ref();
        let actor = self.authorize_checklist(&request, Some(input), action::IMPORT).await?;
        if !checklist::CREATES_EVERYTHING {
            return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-checklist-off"));
        }
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let person = Person { role: &role, actor, preferences: &preferences };
        let (created, refused) = checklist::create(&self.db_pool, &self.indexer_tx, &person, input).await?;
        Ok(Response::new(CreateMissingRecordsResponse {
            checklist: Some(self.checklist(&request, Some(input), &refused).await?),
            created: checklist::named(&self.db_pool, &role, &input.year, created).await?,
        }))
    }

    async fn decide_received_invoice(
        &self,
        request: Request<DecideReceivedInvoiceRequest>,
    ) -> Result<Response<InvoiceChecklist>, Status> {
        let input = request.get_ref();
        let actor = self.authorize_checklist(&request, input.checklist.as_ref(), action::IMPORT).await?;
        checklist::decide(&self.db_pool, actor, input).await?;
        Ok(Response::new(self.checklist(&request, input.checklist.as_ref(), &Default::default()).await?))
    }

    async fn recheck_received_invoice(
        &self,
        request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut document = checklist::recheck(&self.db_pool, input).await?;
        storage::report_links(&self.db_pool, &role, std::slice::from_mut(&mut document)).await?;
        Ok(Response::new(document))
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
