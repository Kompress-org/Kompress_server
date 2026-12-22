use super::*;
use crate::{
    auth::rbac,
    catalog::shared::{
        read_plan_cache,
        table_resolution::{require_data_scope, resolve_visible_table},
    },
    db::DatabaseContext,
};
use api::{Kind, vat_server::Vat};
use std::collections::BTreeSet;
use tonic::{Request, Response};

pub struct VatService {
    pub db_pool: DatabaseContext,
}

#[tonic::async_trait]
impl Vat for VatService {
    async fn get_vat_setup(
        &self,
        request: Request<api::Profile>,
    ) -> Result<Response<api::Setup>, Status> {
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let profile = &request.into_inner().profile_name;
        let mut tx = self.db_pool.begin().await.map_err(internal)?;
        let schema = require_data_scope(&mut *tx, profile).await?;
        let enabled = crate::capabilities::for_profile_on(&mut tx, profile)
            .await?
            .contains(ID);
        let mut result = api::Setup {
            enabled,
            ..Default::default()
        };
        if !enabled {
            return Ok(Response::new(result));
        }
        let mut visible = BTreeSet::new();
        let tables: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, table_name FROM table_definitions t
             WHERE schema_id = $1 AND NOT deleted AND table_kind = 'dynamic'
               AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = t.id)
             ORDER BY table_name",
        )
        .bind(schema)
        .fetch_all(&mut *tx)
        .await
        .map_err(internal)?;
        for (id, name) in tables {
            match rbac::authorize_catalogue_read_on(&mut tx, &role, id).await {
                Ok(()) => {
                    visible.insert(id);
                }
                Err(e) if e.code() == Code::PermissionDenied => continue,
                Err(e) => return Err(e),
            }
            if name == "sadzby_dph" {
                result.rates = name.clone()
            }
            let mut columns = Vec::new();
            let fields: Vec<(String, String, Option<String>, bool)> = sqlx::query_as(
                "SELECT display_name, field_type, currency,
                        generated_role IS NOT NULL
                        OR EXISTS (SELECT 1 FROM table_scripts
                                   WHERE table_definitions_id = $1 AND target_column = c.physical_name)
                        OR EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = c.id)
                 FROM table_definition_columns c
                 WHERE table_definition_id = $1 AND child_link_column_id IS NULL ORDER BY ordinal",
            )
            .bind(id)
            .fetch_all(&mut *tx)
            .await
            .map_err(internal)?;
            for (name, ty, currency, computed) in fields {
                let ty = FieldType::parse(&ty).map_err(internal)?;
                let kind = match &ty {
                    FieldType::Date => Kind::Date,
                    FieldType::Money => Kind::Money,
                    FieldType::Numeric => Kind::Number,
                    FieldType::Text => Kind::Text,
                    FieldType::Currency => Kind::Currency,
                    FieldType::Link(_) => Kind::Link,
                    _ => continue,
                };
                columns.push(api::Column {
                    name,
                    kind: kind as i32,
                    currency: currency.unwrap_or_default(),
                    computed,
                    target: ty.link_target().unwrap_or_default().into(),
                });
            }
            result.tables.push(api::Table { name, columns });
        }
        for f in configuration::all(&mut tx, schema).await? {
            if f.tables().iter().all(|id| visible.contains(id)) {
                let spec = f.spec(&mut tx).await?;
                result.rates = spec.rates.clone();
                result.documents.push(spec.into());
            }
        }
        Ok(Response::new(result))
    }

    async fn get_vat_breakdown(
        &self,
        request: Request<api::BreakdownRequest>,
    ) -> Result<Response<api::Breakdown>, Status> {
        use common::iso_money::money_to_proto;
        let role = rbac::role_of(&self.db_pool, &request).await?;
        let input = request.into_inner();
        let header = rbac::guard::authorize_table_read_for_role(
            &self.db_pool, &role, &input.profile_name, &input.header,
        ).await?;
        let mut tx = self.db_pool.begin().await.map_err(internal)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx).await.map_err(internal)?;
        require_data_scope(&mut *tx, &input.profile_name).await?;
        let Some(document) = definition(&mut tx, header.table_definition_id).await? else {
            return Ok(Response::new(api::Breakdown::default()));
        };
        for table in [document.family.lines, document.family.summary] {
            rbac::authorize_catalogue_read_on(&mut tx, &role, table).await?;
        }
        let Outcome::Calculated { result, .. } = document.invoice(&mut tx, input.record_id, Mode::Read).await? else {
            return Err(crate::i18n::status(Code::NotFound, "server-60de363f3674"));
        };
        let mut response = api::Breakdown::default();
        match result {
            Err(problem) => response.problem = Some(api::Problem {
                message_key: problem.key.to_owned(),
                message_args: problem.args.into_iter().map(|(key, value)| (key.to_owned(), value)).collect(),
            }),
            Ok(totals) => {
                let summary = &totals.summary;
                response.net = Some(money_to_proto(&summary.net));
                response.tax = Some(money_to_proto(&summary.vat));
                response.gross = Some(money_to_proto(&summary.gross));
                for group in &summary.groups {
                    let scale = group.exact_tax.fractional_digit_count().max(i64::from(group.base.currency().exponent));
                    response.rates.push(api::RateBreakdown {
                        category: group.category.code().into(),
                        rate: group.rate.map(|r| r.normalize().to_string()).unwrap_or_default(),
                        base: Some(money_to_proto(&group.base)),
                        exact_tax: group.exact_tax.with_scale(scale).to_plain_string(),
                        tax: Some(money_to_proto(&group.vat)),
                        reason: totals.reason(group).and_then(|r| {
                            r.text.as_ref().filter(|text| !text.trim().is_empty()).or(r.code.as_ref())
                        }).cloned().unwrap_or_default(),
                    });
                }
            }
        }
        Ok(Response::new(response))
    }

    async fn enable_vat(
        &self,
        request: Request<api::EnableRequest>,
    ) -> Result<Response<api::Result>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let actor = rbac::claims(&request)?.sub;
        let input = request.into_inner();
        let spec = input.document.ok_or_else(|| configuration::unknown_setting("document"))?.try_into()?;
        let change = read_plan_cache::begin_schema_change(&self.db_pool).await;
        let mut tx = self.db_pool.begin().await.map_err(internal)?;
        let schema = lock(&mut tx, &input.profile_name).await?;
        let adoption =
            configuration::enable(&mut tx, schema, &input.profile_name, spec, false, Some(actor)).await?;
        let applied = input.overwrite || adoption.replaced.count == 0;
        if applied {
            change.commit(tx).await?;
        } else {
            tx.rollback().await.map_err(internal)?;
        }
        Ok(Response::new(api::Result {
            applied,
            replaced: Some(adoption.replaced.into()),
            uncalculable: Some(adoption.uncalculable.into()),
            locked: adoption.locked,
        }))
    }
    async fn disable_vat(
        &self,
        request: Request<api::DisableRequest>,
    ) -> Result<Response<api::Disabled>, Status> {
        rbac::authorize_area(&self.db_pool, &request, rbac::area::TABLE).await?;
        let input = request.into_inner();
        let change = read_plan_cache::begin_schema_change(&self.db_pool).await;
        let mut tx = self.db_pool.begin().await.map_err(internal)?;
        let schema = lock(&mut tx, &input.profile_name).await?;
        let header = resolve_visible_table(&mut *tx, &input.profile_name, &input.header).await?;
        sqlx::query("DELETE FROM vat_documents WHERE schema_id = $1 AND header = $2")
            .bind(schema)
            .bind(header.table_definition_id)
            .execute(&mut *tx)
            .await
            .map_err(internal)?;
        change.commit(tx).await?;
        Ok(Response::new(api::Disabled {}))
    }
}

impl From<configuration::Affected> for api::Affected {
    fn from(value: configuration::Affected) -> Self {
        let documents = value.documents.into_iter().map(|(name, problem)| {
            let (message_key, message_args) = problem
                .map(|problem| {
                    let args = problem.args.into_iter();
                    (problem.key.to_owned(), args.map(|(key, arg)| (key.to_owned(), arg)).collect())
                })
                .unwrap_or_default();
            api::AffectedDocument { name, message_key, message_args }
        });
        Self { count: value.count, documents: documents.collect() }
    }
}

async fn lock(tx: Tx<'_, '_>, profile: &str) -> Result<i64, Status> {
    crate::capabilities::runtime::configuration::lock_configuration(tx).await?;
    crate::capabilities::for_profile_on(tx, profile)
        .await?
        .require_modules(&[ID])?;
    require_data_scope(&mut **tx, profile).await
}
