use super::{integrations, model, storage};
use crate::auth::rbac::{self, action};
use crate::db::DatabaseContext;
use common::proto::komp_ac::sales::{self as api, sales_server::Sales};
use prost::Message;
use sqlx::Row;
use tonic::{Request, Response, Status};

pub struct SalesService {
    pub db_pool: DatabaseContext,
    pub indexer_tx: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    writer: tokio::sync::Mutex<()>,
}
impl SalesService {
    pub fn new(
        db_pool: DatabaseContext,
        indexer_tx: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    ) -> Self {
        Self {
            db_pool,
            indexer_tx,
            writer: tokio::sync::Mutex::new(()),
        }
    }

    async fn authorize<T>(
        &self,
        request: &Request<T>,
        profile: &str,
        table: &str,
        action: &str,
    ) -> Result<(String, uuid::Uuid), Status> {
        let role = rbac::role_of(&self.db_pool, request).await?;
        rbac::authorize_table_for_role(&self.db_pool, &role, profile, table, action::READ).await?;
        rbac::authorize_table_for_role(&self.db_pool, &role, profile, table, action).await?;
        Ok((role, rbac::claims(request)?.sub))
    }
    async fn today(&self, actor: uuid::Uuid) -> Result<jiff::civil::Date, Status> {
        let preferences =
            crate::tables_data::grpc::load_user_table_preferences(&self.db_pool, actor).await?;
        let zone =
            jiff::tz::TimeZone::get(&preferences.timezone).map_err(crate::error::internal)?;
        Ok(jiff::Timestamp::now().to_zoned(zone).date())
    }
    async fn view(
        &self,
        connection: &mut sqlx::PgConnection,
        profile: &str,
        schema: i64,
        role: &str,
        sale: &mut api::Sale,
        today: jiff::civil::Date,
    ) -> Result<(), Status> {
        sale.expired = !sale.valid_until.is_empty()
            && model::date(&sale.valid_until)? < today
            && matches!(
                model::state(sale)?,
                api::SaleState::Draft | api::SaleState::Sent
            );
        integrations::progress(connection, profile, schema, role, sale, None).await
    }
}
#[tonic::async_trait]
impl Sales for SalesService {
    async fn get_availability(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Availability>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = &request.get_ref().profile_name;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, profile).await?;
        let enabled = crate::capabilities::runtime::for_profile_on(&mut tx, profile)
            .await?
            .contains(super::ID);
        let mut readable = false;
        if enabled {
            for table in ["sales_quotes", "sales_orders"] {
                match authorize_on(&mut tx, &role, profile, table, action::READ).await {
                    Ok(()) => readable = true,
                    Err(e) if e.code() == tonic::Code::PermissionDenied => {}
                    Err(e) => return Err(e),
                }
            }
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(api::Availability { enabled, readable }))
    }

    async fn get_workspace(
        &self,
        request: Request<api::WorkspaceRequest>,
    ) -> Result<Response<api::Workspace>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let today = self.today(actor).await?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        let mut allowed = Vec::new();
        for (kind, table) in [
            (api::SaleKind::Quote, "sales_quotes"),
            (api::SaleKind::Order, "sales_orders"),
        ] {
            match authorize_on(&mut tx, &role, &input.profile_name, table, action::READ).await {
                Ok(()) => allowed.push(kind),
                Err(e) if e.code() == tonic::Code::PermissionDenied => {}
                Err(e) => return Err(e),
            }
        }
        if allowed.is_empty() {
            return Err(Status::permission_denied("Sales read access is required"));
        }
        let settings = storage::settings(&mut tx, &input.profile_name).await?;
        let mut result = api::Workspace {
            settings: Some(settings),
            today: today.to_string(),
            ..Default::default()
        };
        result.enabled_modules =
            crate::capabilities::runtime::for_profile_on(&mut tx, &input.profile_name)
                .await?
                .ids()
                .into_iter()
                .map(str::to_string)
                .collect();
        let limit = input.limit.clamp(1, 100) as i64;
        if !input.after_id.is_empty() {
            model::identity(&input.after_id)?;
        }
        let documents: Vec<(String, Vec<u8>)> = sqlx::query_as(storage::sql(&input.profile_name,
            "WITH sales_data AS (
                SELECT 'q:' || id::text AS identity, id, document, created_at, 1 AS kind FROM {sales}sales_quotes
                UNION ALL
                SELECT 'o:' || id::text, id, document, created_at, 2 FROM {sales}sales_orders
             )
             SELECT identity, document FROM sales_data
             WHERE kind = ANY($1) AND ($2 = '' OR (created_at, kind, id) < (
                 SELECT created_at, kind, id FROM sales_data WHERE identity = $2
             ))
             ORDER BY created_at DESC, kind DESC, id DESC LIMIT $3"))
            .bind(allowed.iter().map(|v| *v as i32).collect::<Vec<_>>()).bind(&input.after_id).bind(limit + 1).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        if documents.len() > limit as usize {
            result.next_after_id = documents[limit as usize - 1].0.clone();
        }
        for (_, bytes) in documents.into_iter().take(limit as usize) {
            let mut sale = storage::decode(&bytes)?;
            self.view(
                &mut tx,
                &input.profile_name,
                schema,
                &role,
                &mut sale,
                today,
            )
            .await?;
            result.sales.push(sale);
        }
        let tables: Vec<i64> = sqlx::query_scalar("SELECT d.id FROM table_definitions d JOIN schemas s ON s.id = d.schema_id WHERE d.deleted = FALSE AND (d.schema_id = $1 OR s.name = 'global') ORDER BY d.table_name")
            .bind(schema).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        for id in tables {
            let source =
                match integrations::source(&mut tx, schema, &role, &id.to_string(), false).await {
                    Ok(s) => s,
                    Err(e)
                        if matches!(
                            e.code(),
                            tonic::Code::PermissionDenied | tonic::Code::NotFound
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => return Err(e),
                };
            let columns = integrations::columns(&mut tx, id)
                .await?
                .into_iter()
                .map(|v| api::Column {
                    id: v.id,
                    name: v.name,
                    field_type: v.kind,
                    linked_table_id: v.linked,
                    currency: v.currency,
                })
                .collect();
            result.tables.push(api::Table {
                id: id.to_string(),
                name: source.relation,
                columns,
            });
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(result))
    }
    async fn save_settings(
        &self,
        request: Request<api::SaveSettingsRequest>,
    ) -> Result<Response<api::Settings>, Status> {
        // The record API also borrows connections for metadata. Do not let queued
        // Sales writers occupy the pool while another Sales transaction needs it.
        let _writer = self.writer.lock().await;
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let (role, _) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "sales_quotes",
                action::READ,
            )
            .await?;
        let input = request.into_inner();
        let mut settings = input
            .settings
            .ok_or_else(|| Status::invalid_argument("Settings required"))?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        storage::lock(&mut tx, schema).await?;
        let previous = storage::settings(&mut tx, &input.profile_name).await?;
        if previous.revision != settings.revision {
            return Err(Status::aborted(
                "Sales settings changed; reload before saving",
            ));
        }
        integrations::validate_settings(&mut tx, schema, &role, &settings).await?;
        settings.revision = (previous
            .revision
            .parse::<i64>()
            .map_err(crate::error::internal)?
            + 1)
        .to_string();
        sqlx::query(storage::sql(&input.profile_name, "INSERT INTO {sales}sales_settings (id, revision, settings) VALUES (1, $1, $2) ON CONFLICT (id) DO UPDATE SET revision = EXCLUDED.revision, settings = EXCLUDED.settings"))
            .bind(model::id(&settings.revision)?).bind(settings.encode_to_vec()).execute(&mut *tx).await.map_err(crate::error::internal)?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(settings))
    }
    async fn save_quote(
        &self,
        request: Request<api::SaveQuoteRequest>,
    ) -> Result<Response<api::Sale>, Status> {
        // The record API also borrows connections for metadata. Do not let queued
        // Sales writers occupy the pool while another Sales transaction needs it.
        let _writer = self.writer.lock().await;
        let quote = request
            .get_ref()
            .quote
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("Quote required"))?;
        let (role, actor) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "sales_quotes",
                if quote.id.is_empty() {
                    action::INSERT
                } else {
                    action::UPDATE
                },
            )
            .await?;
        if quote.kind != api::SaleKind::Quote as i32 || quote.state != api::SaleState::Draft as i32
        {
            return Err(Status::invalid_argument("Only draft quotes can be saved"));
        }
        let input = request.into_inner();
        let bytes = input.encode_to_vec();
        let mut quote = input
            .quote
            .clone()
            .ok_or_else(|| Status::invalid_argument("Quote required"))?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        storage::lock(&mut tx, schema).await?;
        if let Some(result) = storage::replay(
            &mut tx,
            &input.profile_name,
            &input.operation_id,
            actor,
            &bytes,
        )
        .await?
        {
            return Ok(Response::new(result));
        }
        if !quote.id.is_empty() {
            if model::identity(&quote.id)?.0 != api::SaleKind::Quote {
                return Err(Status::invalid_argument("Only quotes can be edited"));
            }
            let previous = storage::get(&mut tx, &input.profile_name, &quote.id).await?;
            if previous.revision != quote.revision {
                return Err(Status::aborted("Quote changed; reload before saving"));
            }
            if model::state(&previous)? != api::SaleState::Draft {
                return Err(Status::failed_precondition(
                    "Revise the quote before editing",
                ));
            }
            quote.number = previous.number;
            quote.activity = previous.activity;
        } else {
            quote.activity.clear();
            quote.number.clear();
            quote.revision.clear();
        }
        quote.kind = api::SaleKind::Quote as i32;
        quote.state = api::SaleState::Draft as i32;
        quote.order_id.clear();
        quote.quote_id.clear();
        model::validate(&mut quote)?;
        let settings = storage::settings(&mut tx, &input.profile_name).await?;
        integrations::validate_quote(&mut tx, schema, &role, &settings, &quote).await?;
        storage::audit(&mut quote, actor, "Quote saved".into());
        storage::persist(&mut tx, &input.profile_name, &mut quote).await?;
        storage::remember(
            &mut tx,
            &input.profile_name,
            &input.operation_id,
            actor,
            &bytes,
            &quote,
        )
        .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(quote))
    }
    async fn act(
        &self,
        request: Request<api::ActionRequest>,
    ) -> Result<Response<api::Sale>, Status> {
        // The record API also borrows connections for metadata. Do not let queued
        // Sales writers occupy the pool while another Sales transaction needs it.
        let _writer = self.writer.lock().await;
        let _read_plans = crate::catalog::shared::read_plan_cache::read(&self.db_pool).await;
        let input = request.get_ref();
        let kind = model::identity(&input.sale_id)?.0;
        let operation = api::SalesAction::try_from(input.action)
            .ok()
            .filter(|v| *v != api::SalesAction::Unspecified)
            .ok_or_else(|| Status::invalid_argument("Unknown sales action"))?;
        let (role, actor) = self
            .authorize(
                &request,
                &input.profile_name,
                model::table(kind)?,
                action::UPDATE,
            )
            .await?;
        if operation == api::SalesAction::Accept {
            rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                &input.profile_name,
                "sales_orders",
                action::INSERT,
            )
            .await?;
            rbac::authorize_table_for_role(
                &self.db_pool,
                &role,
                &input.profile_name,
                "sales_orders",
                action::READ,
            )
            .await?;
        }
        let today = self.today(actor).await?;
        let input = request.into_inner();
        let bytes = input.encode_to_vec();
        if input.reason.len() > 2000 {
            return Err(Status::invalid_argument("Reason is too long"));
        }
        if matches!(
            operation,
            api::SalesAction::Cancel
                | api::SalesAction::Revise
                | api::SalesAction::Return
                | api::SalesAction::Credit
        ) && input.reason.trim().is_empty()
        {
            return Err(Status::invalid_argument("A reason is required"));
        }
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        storage::lock(&mut tx, schema).await?;
        if let Some(result) = storage::replay(
            &mut tx,
            &input.profile_name,
            &input.operation_id,
            actor,
            &bytes,
        )
        .await?
        {
            return Ok(Response::new(result));
        }
        let mut sale = storage::get(&mut tx, &input.profile_name, &input.sale_id).await?;
        if sale.revision != input.expected_revision {
            return Err(Status::aborted("Sale changed; reload before proceeding"));
        }
        model::ensure_transition(&sale, operation, today)?;
        match operation {
            api::SalesAction::MarkSent => sale.state = api::SaleState::Sent as i32,
            api::SalesAction::Revise => sale.state = api::SaleState::Draft as i32,
            api::SalesAction::Cancel => sale.state = api::SaleState::Cancelled as i32,
            api::SalesAction::Accept => {
                let mut order = sale.clone();
                order.id.clear();
                order.revision.clear();
                order.number.clear();
                order.order_id.clear();
                order.quote_id = sale.id.clone();
                order.kind = api::SaleKind::Order as i32;
                order.state = api::SaleState::Confirmed as i32;
                order.activity.clear();
                storage::audit(&mut order, actor, format!("Created from {}", sale.number));
                storage::persist(&mut tx, &input.profile_name, &mut order).await?;
                sale.order_id = order.id.clone();
                sale.state = api::SaleState::Accepted as i32;
                storage::audit(&mut sale, actor, format!("Accepted into {}", order.number));
                storage::persist(&mut tx, &input.profile_name, &mut sale).await?;
                storage::remember(
                    &mut tx,
                    &input.profile_name,
                    &input.operation_id,
                    actor,
                    &bytes,
                    &order,
                )
                .await?;
                tx.commit().await.map_err(crate::error::internal)?;
                return Ok(Response::new(order));
            }
            api::SalesAction::Deliver
            | api::SalesAction::Invoice
            | api::SalesAction::Return
            | api::SalesAction::Credit => {
                tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    integrations::create(
                        self,
                        &mut tx,
                        &input.profile_name,
                        schema,
                        &role,
                        actor,
                        &mut sale,
                        &input,
                    ),
                )
                .await
                .map_err(|_| {
                    Status::deadline_exceeded(
                        "Document creation timed out; the transaction was rolled back",
                    )
                })??;
            }
            api::SalesAction::Unspecified => {
                return Err(Status::invalid_argument("Action required"));
            }
        }
        let label = match operation {
            api::SalesAction::MarkSent => "Marked sent",
            api::SalesAction::Revise => "Revision opened",
            api::SalesAction::Cancel => "Cancelled",
            api::SalesAction::Deliver => "Delivery created",
            api::SalesAction::Invoice => "Invoice created",
            api::SalesAction::Return => "Return created",
            api::SalesAction::Credit => "Credit created",
            _ => "Updated",
        };
        storage::audit(
            &mut sale,
            actor,
            if input.reason.is_empty() {
                label.into()
            } else {
                format!("{label}: {}", input.reason)
            },
        );
        storage::persist(&mut tx, &input.profile_name, &mut sale).await?;
        storage::remember(
            &mut tx,
            &input.profile_name,
            &input.operation_id,
            actor,
            &bytes,
            &sale,
        )
        .await?;
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(sale))
    }
    async fn get_sale(
        &self,
        request: Request<api::GetSaleRequest>,
    ) -> Result<Response<api::Sale>, Status> {
        let input = request.get_ref();
        let kind = model::identity(&input.sale_id)?.0;
        let (role, actor) = self
            .authorize(
                &request,
                &input.profile_name,
                model::table(kind)?,
                action::READ,
            )
            .await?;
        let today = self.today(actor).await?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        let mut sale = storage::version(
            &mut tx,
            &input.profile_name,
            &input.sale_id,
            &input.revision,
        )
        .await?;
        if input.revision.is_empty() {
            self.view(
                &mut tx,
                &input.profile_name,
                schema,
                &role,
                &mut sale,
                today,
            )
            .await?;
        }
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(sale))
    }
    async fn get_choices(
        &self,
        request: Request<api::ChoicesRequest>,
    ) -> Result<Response<api::Choices>, Status> {
        let (role, _) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "sales_quotes",
                action::READ,
            )
            .await?;
        let input = request.into_inner();
        if input.search.len() > 200 {
            return Err(Status::invalid_argument("Search is too long"));
        }
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        let settings = storage::settings(&mut tx, &input.profile_name).await?;
        if input.table_id != settings.customer_table_id && input.table_id != settings.item_table_id
        {
            return Err(Status::invalid_argument(
                "Choose a configured customer or item directory",
            ));
        }
        let source = integrations::source(&mut tx, schema, &role, &input.table_id, false).await?;
        let columns = integrations::columns(&mut tx, model::id(&input.table_id)?).await?;
        let label = columns
            .iter()
            .find(|v| matches!(v.kind.as_str(), "text" | "string"))
            .map(|v| {
                format!(
                    "COALESCE(r.{}, '')",
                    crate::catalog::shared::table_source::quote(&v.physical)
                )
            })
            .unwrap_or_else(|| "r.id::text".into());
        let rows: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!("SELECT r.id, {label} FROM {} r WHERE r.deleted = FALSE AND ($1 = '' OR strpos(lower({label}), lower($1)) > 0) ORDER BY r.id DESC LIMIT 30", source.read_sql())))
            .bind(&input.search).fetch_all(&mut *tx).await.map_err(crate::error::internal)?;
        let choices = rows
            .into_iter()
            .map(|(id, label)| api::Choice {
                record: Some(api::RecordRef {
                    table_id: input.table_id.clone(),
                    row_id: id.to_string(),
                }),
                label,
            })
            .collect();
        tx.commit().await.map_err(crate::error::internal)?;
        Ok(Response::new(api::Choices { choices }))
    }
    async fn preview_price(
        &self,
        request: Request<api::PriceRequest>,
    ) -> Result<Response<api::PriceSuggestion>, Status> {
        use common::proto::komp_ac::pricing::{self as pricing, pricing_server::Pricing};
        let (role, _) = self
            .authorize(
                &request,
                &request.get_ref().profile_name,
                "sales_quotes",
                action::READ,
            )
            .await?;
        let metadata = request.metadata().clone();
        let claims = rbac::claims(&request)?.clone();
        let input = request.into_inner();
        let quote = input
            .quote
            .ok_or_else(|| Status::invalid_argument("Quote required"))?;
        let line = quote
            .lines
            .iter()
            .find(|v| v.id == input.line_id)
            .ok_or_else(|| Status::invalid_argument("Line required"))?;
        let mut tx = self.db_pool.begin().await.map_err(crate::error::internal)?;
        let schema = storage::scope(&mut tx, &input.profile_name).await?;
        let settings = storage::settings(&mut tx, &input.profile_name).await?;
        let binding = settings
            .bindings
            .iter()
            .find(|v| v.kind == api::IntegrationKind::Pricing as i32)
            .ok_or_else(|| Status::failed_precondition("Configure pricing suggestions first"))?;
        let source = integrations::source(&mut tx, schema, &role, &binding.table_id, false).await?;
        integrations::validate_quote(&mut tx, schema, &role, &settings, &quote).await?;
        let row = integrations::mapped_row(
            &mut tx,
            &binding.table_id,
            &binding.fields,
            &binding.defaults,
            &quote,
            Some(line),
            &line.quantity,
            &quote.date,
            None,
        )
        .await?;
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut *tx,
            model::id(&binding.table_id)?,
            &[],
        )
        .await
        .map_err(crate::error::internal)?;
        let names = crate::catalog::shared::row_data::ColumnNames::from_mappings(&columns)?;
        let data = row
            .into_inner()
            .into_iter()
            .map(|(k, v)| Ok((names.alias(&k)?.to_string(), v)))
            .collect::<Result<_, Status>>()?;
        tx.commit().await.map_err(crate::error::internal)?;
        let mut forward = Request::new(pricing::PreviewPricingRequest {
            profile_name: input.profile_name,
            table_name: source.relation,
            data,
            ..Default::default()
        });
        *forward.metadata_mut() = metadata;
        forward.extensions_mut().insert(claims);
        let service = crate::modules::pricing::grpc::PricingService {
            db_pool: self.db_pool.clone(),
            indexer_tx: self.indexer_tx.clone(),
        };
        let result = service.preview_pricing(forward).await?.into_inner();
        let prices: Vec<_> = result
            .prices
            .into_iter()
            .filter_map(|v| v.suggested_price)
            .collect();
        if prices.len() > 1 {
            return Err(Status::failed_precondition(
                "Pricing source returns several price fields; configure an unambiguous source",
            ));
        }
        Ok(Response::new(match prices.into_iter().next() {
            Some(v) if v.currency == quote.currency => api::PriceSuggestion {
                amount: v.amount,
                currency: v.currency,
                found: true,
            },
            Some(_) => {
                return Err(Status::failed_precondition(
                    "Suggested price currency differs from the quote",
                ));
            }
            None => api::PriceSuggestion::default(),
        }))
    }
    async fn preview_document(
        &self,
        request: Request<api::GetSaleRequest>,
    ) -> Result<Response<api::DocumentPreview>, Status> {
        let sale = self.get_sale(request).await?.into_inner();
        let mut text = format!(
            "{}\nDate: {}\n{}\n{}\n\n",
            sale.number,
            sale.date,
            sale.customer
                .as_ref()
                .map(|v| v.name.as_str())
                .unwrap_or_default(),
            sale.customer
                .as_ref()
                .map(|v| v.address.as_str())
                .unwrap_or_default()
        );
        for line in &sale.lines {
            text.push_str(&format!(
                "{} — {} {} × {} {} = {} {}\n",
                line.description,
                line.quantity,
                line.unit,
                line.unit_price,
                sale.currency,
                line.total,
                sale.currency
            ));
        }
        text.push_str(&format!(
            "\nTotal before tax: {} {}\nValid until: {}\nPromised delivery: {}\n\n{}",
            sale.total, sale.currency, sale.valid_until, sale.promised_date, sale.terms
        ));
        Ok(Response::new(api::DocumentPreview { text }))
    }
}

async fn authorize_on(
    connection: &mut sqlx::PgConnection,
    role: &str,
    profile: &str,
    table: &str,
    action: &str,
) -> Result<(), Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut *connection,
        profile,
        table,
    )
    .await?;
    rbac::authorize_catalogue_on(connection, role, resolved.table_definition_id, action).await
}
