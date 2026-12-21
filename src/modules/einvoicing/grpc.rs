use common::proto::kompress::document_data::DocumentRevisionRequest;
use common::proto::kompress::einvoicing::{einvoicing_server::Einvoicing, *};
use jiff::civil::Date;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{archive, incoming, local_validation, postman, presets, providers, service, source, storage};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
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

    /// An exact revision is authorized by its original sources even when
    /// the channel has changed. Only editors may dispatch an issued invoice.
    async fn authorize_document<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        channel: &str,
        revision: Option<&DocumentRevisionRequest>,
        root_action: &str,
    ) -> Result<(Uuid, Date), Status> {
        let role = rbac::role_of(&self.db_pool, request).await?;
        let actor = if let Some(revision) = revision {
            if revision.profile_name != profile {
                return Err(super::invalid_channel("the document belongs to another profile"));
            }
            let documents = crate::documents::grpc::DocumentDataServiceImpl {
                db_pool: self.db_pool.pool().clone(),
            };
            let snapshot = documents.require_document(&role, profile, revision.document_id, revision.expected_version_number).await?;
            let root = snapshot.source_records.first()
                .ok_or_else(|| crate::error::internal("missing invoice source"))?;
            authorize_table_action(&self.db_pool, request, profile, &root.table_name, root_action).await?
        } else {
            let mapping = service::channel_mapping(&self.db_pool, profile, channel).await?;
            let template =
                crate::modules::xml::service::template(&self.db_pool, profile, &mapping).await?;
            let mut actor = None;
            for table in template.read_tables() {
                actor = Some(authorize_table_action(&self.db_pool, request, profile, table, action::READ).await?);
            }
            actor.ok_or_else(|| crate::error::internal("XML mapping has no tables"))?
        };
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

    async fn caller<T>(&self, request: &Request<T>) -> Result<source::service::Caller, Status> {
        Ok(source::service::Caller {
            role: rbac::role_of(&self.db_pool, request).await?,
            actor: rbac::claims(request)?.sub,
        })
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
        let channel = request.into_inner().channel.unwrap_or_default();
        Ok(Response::new(
            service::put_channel(&self.db_pool, channel).await?,
        ))
    }

    async fn list_channels(
        &self,
        request: Request<ListChannelsRequest>,
    ) -> Result<Response<ListChannelsResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(ListChannelsResponse {
            channels: service::list_channels(&self.db_pool, &request.get_ref().profile_name)
                .await?,
        }))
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
        let (_, today) = self
            .authorize_document(&request, &input.profile_name, &input.channel,
                input.document_revision.as_ref(), action::READ)
            .await?;
        Ok(Response::new(
            service::check_document(&self.db_pool, input, today).await?,
        ))
    }

    async fn send_document(
        &self,
        request: Request<SendDocumentRequest>,
    ) -> Result<Response<SendDocumentResponse>, Status> {
        let input = request.get_ref();
        let (actor, today) = self
            .authorize_document(&request, &input.profile_name, &input.channel,
                input.document_revision.as_ref(), action::UPDATE)
            .await?;
        if input.archive {
            authorize_table_action(
                &self.db_pool,
                &request,
                &input.profile_name,
                crate::modules::legal_archive::TABLE,
                action::INSERT,
            )
            .await?;
        }
        Ok(Response::new(
            service::send_document(&self.db_pool, input, Some(actor), today).await?,
        ))
    }

    async fn list_deliveries(
        &self,
        request: Request<ListDeliveriesRequest>,
    ) -> Result<Response<ListDeliveriesResponse>, Status> {
        let input = request.get_ref();
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut deliveries = service::list_deliveries(
            &self.db_pool, &input.profile_name, &input.channel, input.record_id,
        ).await?;
        let ids = deliveries.iter().map(|delivery| delivery.id).collect::<Vec<_>>();
        let visible = storage::delivery_sources(&self.db_pool, &role, &input.profile_name, &ids).await?;
        deliveries.retain(|delivery| matches!(visible.get(&delivery.id), Some(Some(_))));
        for delivery in deliveries.iter_mut().filter(|delivery| delivery.can_reconcile) {
            if let Some(Some(root)) = visible.get(&delivery.id) {
                let object = rbac::table_object(&input.profile_name, root);
                delivery.can_reconcile = !rbac::allowed_table_actions(&role, &object, false, &[action::UPDATE])?.is_empty();
            }
        }
        Ok(Response::new(ListDeliveriesResponse { deliveries }))
    }

    async fn sync_delivery(
        &self,
        request: Request<SyncDeliveryRequest>,
    ) -> Result<Response<Delivery>, Status> {
        let input = request.get_ref();
        self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        Ok(Response::new(postman::sync(&self.db_pool, input).await?))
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

    /// Receiving stores only inbox records, independently of business mappings.
    async fn receive_documents(
        &self,
        request: Request<ReceiveDocumentsRequest>,
    ) -> Result<Response<ReceiveDocumentsResponse>, Status> {
        let input = request.get_ref();
        let actor = self
            .authorize_inbox(&request, &input.profile_name, action::IMPORT)
            .await?;
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        // A document an earlier receive was asked to archive is archived when
        // it is finished, so whether the user may archive is known even when
        // this receive does not ask to.
        let may_archive = match authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            crate::modules::legal_archive::TABLE,
            action::INSERT,
        )
        .await
        {
            Ok(_) => true,
            Err(status)
                if !input.archive
                    && matches!(
                        status.code(),
                        tonic::Code::PermissionDenied | tonic::Code::NotFound
                    ) =>
            {
                false
            }
            Err(status) => return Err(status),
        };
        Ok(Response::new(
            service::receive_documents(&self.db_pool, actor, may_archive, input).await?,
        ))
    }

    async fn list_received_documents(
        &self,
        request: Request<ListReceivedDocumentsRequest>,
    ) -> Result<Response<ListReceivedDocumentsResponse>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        Ok(Response::new(
            service::list_received(&self.db_pool, input).await?,
        ))
    }

    async fn get_received_document(
        &self,
        request: Request<GetReceivedDocumentRequest>,
    ) -> Result<Response<GetReceivedDocumentResponse>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        Ok(Response::new(
            service::get_received(&self.db_pool, input).await?,
        ))
    }

    async fn list_received_history(
        &self,
        request: Request<ListReceivedHistoryRequest>,
    ) -> Result<Response<ListReceivedHistoryResponse>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        Ok(Response::new(service::list_received_history(&self.db_pool, input).await?))
    }

    async fn recheck_received_document(
        &self,
        request: Request<RecheckReceivedDocumentRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        let actor = self.authorize_inbox(&request, &input.profile_name, action::UPDATE).await?;
        Ok(Response::new(incoming::recheck(&self.db_pool, actor, input).await?))
    }

    async fn decide_received_document(
        &self,
        request: Request<DecideReceivedDocumentRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        let actor = self.authorize_inbox(&request, &input.profile_name, action::UPDATE).await?;
        Ok(Response::new(incoming::decide(&self.db_pool, actor, input).await?))
    }

    async fn withdraw_received_decision(
        &self,
        request: Request<WithdrawReceivedDecisionRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        let actor = self.authorize_inbox(&request, &input.profile_name, action::UPDATE).await?;
        Ok(Response::new(incoming::withdraw(&self.db_pool, actor, input).await?))
    }

    async fn close_received_without_posting(
        &self,
        request: Request<CloseReceivedWithoutPostingRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        let actor = self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        rbac::authorize_journal(&self.db_pool, &request, &input.profile_name, action::INSERT).await?;
        Ok(Response::new(incoming::close_without_posting(&self.db_pool, actor, input).await?))
    }

    async fn preview_received_journal(
        &self,
        request: Request<CreateReceivedJournalRequest>,
    ) -> Result<Response<ReceivedJournalPreview>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        rbac::authorize_journal(&self.db_pool, &request, &input.profile_name, action::INSERT).await?;
        Ok(Response::new(incoming::preview_journal(&self.db_pool, input).await?))
    }

    async fn create_received_journal(
        &self,
        request: Request<CreateReceivedJournalRequest>,
    ) -> Result<Response<ReceivedDocument>, Status> {
        let input = request.get_ref();
        let actor = self.authorize_inbox(&request, &input.profile_name, action::READ).await?;
        rbac::authorize_journal(&self.db_pool, &request, &input.profile_name, action::INSERT).await?;
        Ok(Response::new(
            incoming::create_journal(&self.db_pool, &self.indexer_tx, actor, input).await?,
        ))
    }

    /// Archiving a sent document afterwards takes `insert` on the archive and
    /// `read` on the table of the record it sent.
    async fn archive_delivery(
        &self,
        request: Request<ArchiveDeliveryRequest>,
    ) -> Result<Response<ArchiveDeliveryResponse>, Status> {
        let input = request.get_ref();
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            crate::modules::legal_archive::TABLE,
            action::INSERT,
        )
        .await?;
        self.delivery_source(&request, &input.profile_name, input.delivery_id).await?;
        Ok(Response::new(
            archive::archive_delivery(
                &self.db_pool,
                &input.profile_name,
                input.delivery_id,
                Some(actor),
            )
            .await?,
        ))
    }

    /// Archiving a received document afterwards takes `read` on the inbox
    /// and `insert` on the archive.
    async fn archive_inbox_entry(
        &self,
        request: Request<ArchiveInboxEntryRequest>,
    ) -> Result<Response<ArchiveInboxEntryResponse>, Status> {
        let input = request.get_ref();
        self.authorize_inbox(&request, &input.profile_name, action::READ)
            .await?;
        let actor = authorize_table_action(
            &self.db_pool,
            &request,
            &input.profile_name,
            crate::modules::legal_archive::TABLE,
            action::INSERT,
        )
        .await?;
        Ok(Response::new(
            archive::archive_inbox_entry(
                &self.db_pool,
                &input.profile_name,
                input.inbox_id,
                Some(actor),
            )
            .await?,
        ))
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

    async fn put_invoice_source(
        &self,
        request: Request<PutInvoiceSourceRequest>,
    ) -> Result<Response<InvoiceSource>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let source = request.into_inner().source.unwrap_or_default();
        Ok(Response::new(source::service::put(&self.db_pool, source).await?))
    }

    async fn get_invoice_source(
        &self,
        request: Request<GetInvoiceSourceRequest>,
    ) -> Result<Response<InvoiceSource>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.get_ref();
        Ok(Response::new(
            source::service::get(&self.db_pool, &role, &input.profile_name, &input.table_name).await?,
        ))
    }

    async fn list_invoice_sources(
        &self,
        request: Request<ListInvoiceSourcesRequest>,
    ) -> Result<Response<ListInvoiceSourcesResponse>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        Ok(Response::new(ListInvoiceSourcesResponse {
            sources: source::service::list(&self.db_pool, &role, &request.get_ref().profile_name).await?,
        }))
    }

    async fn delete_invoice_source(
        &self,
        request: Request<DeleteInvoiceSourceRequest>,
    ) -> Result<Response<DeleteInvoiceSourceResponse>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.get_ref();
        source::service::delete(&self.db_pool, &input.profile_name, &input.table_name).await?;
        Ok(Response::new(DeleteInvoiceSourceResponse {}))
    }

    /// Preparing and creating take `read` on every table the source reads.
    async fn prepare_invoice(
        &self,
        request: Request<PrepareInvoiceRequest>,
    ) -> Result<Response<PrepareInvoiceResponse>, Status> {
        let caller = self.caller(&request).await?;
        Ok(Response::new(
            source::service::prepare(&self.db_pool, &caller, request.get_ref()).await?,
        ))
    }

    /// Calculating touches no stored data.
    async fn calculate_invoice(
        &self,
        request: Request<CalculateInvoiceRequest>,
    ) -> Result<Response<CalculateInvoiceResponse>, Status> {
        rbac::role_of(&self.db_pool, &request).await?;
        let draft = request.into_inner().draft.unwrap_or_default();
        Ok(Response::new(source::service::calculate(&draft)?))
    }

    /// Creating also takes `insert` on the invoice tables it writes.
    async fn create_invoice(
        &self,
        request: Request<CreateInvoiceRequest>,
    ) -> Result<Response<CreateInvoiceResponse>, Status> {
        let caller = self.caller(&request).await?;
        Ok(Response::new(
            source::service::create(&self.db_pool, &self.indexer_tx, &caller, request.get_ref()).await?,
        ))
    }
}
