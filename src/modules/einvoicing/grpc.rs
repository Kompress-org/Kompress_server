use std::collections::BTreeSet;

use common::proto::kompress::document_data::DocumentRevisionRequest;
use common::proto::kompress::einvoicing::{einvoicing_server::Einvoicing, *};
use jiff::civil::Date;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{archive, presets, providers, service, storage};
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

    /// Importing through a mapping takes `import` on every table it fills.
    async fn authorize_import<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        tables: BTreeSet<&str>,
    ) -> Result<(), Status> {
        for table in tables {
            authorize_table_action(&self.db_pool, request, profile, table, action::IMPORT).await?;
        }
        Ok(())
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
        self.authorize_document(&request, &input.profile_name, &input.channel, None, action::READ)
            .await?;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let mut deliveries = service::list_deliveries(
            &self.db_pool, &input.profile_name, &input.channel, input.record_id,
        ).await?;
        let ids = deliveries.iter().map(|delivery| delivery.id).collect::<Vec<_>>();
        let visible = storage::visible_delivery_ids(&self.db_pool, &role, &input.profile_name, &ids).await?;
        deliveries.retain(|delivery| visible.contains(&delivery.id));
        Ok(Response::new(ListDeliveriesResponse { deliveries }))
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

    /// Receiving loads documents into the inbox, so it takes `import` there,
    /// and on the inbound mapping's tables when the channel has one. A
    /// document of another kind is read by another mapping into the same
    /// table; only those whose tables the user imports into may be used.
    async fn receive_documents(
        &self,
        request: Request<ReceiveDocumentsRequest>,
    ) -> Result<Response<ReceiveDocumentsResponse>, Status> {
        let input = request.get_ref();
        let actor = self
            .authorize_inbox(&request, &input.profile_name, action::IMPORT)
            .await?;
        let mut importable = BTreeSet::new();
        if let Some(mapping) =
            service::inbound_mapping(&self.db_pool, &input.profile_name, &input.channel).await?
        {
            let templates = crate::modules::xml::service::templates_for(
                &self.db_pool,
                &input.profile_name,
                &mapping,
            )
            .await?;
            for (position, template) in templates.into_iter().enumerate() {
                let tables = template.write_tables();
                match self
                    .authorize_import(&request, &input.profile_name, tables)
                    .await
                {
                    Ok(()) => {
                        importable.insert(template.name.clone());
                    }
                    // The channel's own mapping is required; another one
                    // only decides whether its kind of document is imported.
                    Err(status)
                        if position > 0 && status.code() == tonic::Code::PermissionDenied => {}
                    Err(status) => return Err(status),
                }
            }
        }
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
        let preferences = load_user_table_preferences(&self.db_pool, actor).await?;
        let writer = crate::modules::xml::Writer {
            actor,
            timezone: preferences.timezone,
        };
        Ok(Response::new(
            service::receive_documents(
                &self.db_pool,
                &self.indexer_tx,
                &writer,
                &importable,
                may_archive,
                input,
            )
            .await?,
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
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let visible = storage::visible_delivery_ids(
            &self.db_pool, &role, &input.profile_name, &[input.delivery_id],
        ).await?;
        if !visible.contains(&input.delivery_id) {
            return Err(crate::i18n::status(tonic::Code::PermissionDenied, "server-1888a4035671"));
        }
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
}
