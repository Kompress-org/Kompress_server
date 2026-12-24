use super::{
    model::{self, Binding, Conversion, FieldBinding, Fields, Resource},
    storage, tables,
};
use crate::capabilities::RowOptions;
use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    table_source,
};
use crate::catalog::shared::cell::Cell;
use crate::column_types::money::{IsoMoney, money};
use crate::column_types::storage::Storage;
use crate::column_types::temporal::TemporalKind;
use crate::db::DatabaseContext;
use common::proto::kompress::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use common::proto::kompress::common::CellWrite;
use sqlx::PgConnection;
use std::collections::{HashMap, HashSet};
use tonic::Status;

pub(super) struct Mapping {
    pub schema: i64,
    pub currency: &'static rusty_money::iso::Currency,
    pub binding: Binding,
    pub resource: Resource,
    pub table_name: String,
    pub columns: Vec<TableColumnMapping>,
    overridable: HashSet<String>,
}

impl Mapping {
    pub async fn load(
        db: &DatabaseContext,
        schema: i64,
        currency: &'static rusty_money::iso::Currency,
        resource: &Resource,
        binding: Binding,
    ) -> Result<Self, Status> {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        let (table_name, columns) =
            check(&mut connection, schema, currency, resource, &binding).await?;
        let overridable = crate::tables_data::operations::value_overrides::targets(
            &mut *connection, binding.table_id,
        ).await?.into_keys().collect();
        Ok(Self {
            overridable,
            schema,
            currency,
            binding,
            resource: resource.clone(),
            table_name,
            columns,
        })
    }

    fn column(&self, binding: &FieldBinding) -> Result<&TableColumnMapping, Status> {
        self.columns
            .iter()
            .find(|c| c.id == binding.column_id)
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-b8ed947daa71"))
    }

    pub async fn existing_row(
        &self,
        db: &DatabaseContext,
        key: &str,
    ) -> Result<Option<i64>, Status> {
        if self.resource.keys != ["id"] {
            return Ok(None);
        }
        let Some(binding) = self
            .binding
            .fields
            .iter()
            .find(|f| f.field == "id" && f.conversion == Conversion::Direct)
        else {
            return Ok(None);
        };
        let column = self.column(binding)?;
        let source = table_source::load(db, self.binding.table_id).await?;
        let rows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE NOT deleted AND {}::BIGINT = $1 LIMIT 2",
            source.read_sql(),
            table_source::quote(&column.physical_name)
        )))
        .bind(model::number(key)?)
        .fetch_all(db)
        .await
        .map_err(crate::error::internal)?;
        if rows.len() > 1 {
            return Err(crate::i18n::status(
                tonic::Code::Aborted,
                "server-91fb8a6a0217",
            ));
        }
        Ok(rows.first().copied())
    }

    pub async fn read(
        &self,
        db: &DatabaseContext,
        profile: &str,
        id: i64,
    ) -> Result<(Fields, i64), Status> {
        let row = crate::tables_data::operations::get_table_data(
            db,
            GetTableDataRequest {
                profile_name: profile.into(),
                table_name: self.table_name.clone(),
                id,
            },
        )
        .await?;
        let revision = row
            .data
            .get("row_revision")
            .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-337c48aa19f3"))?
            .parse::<i64>()
            .map_err(crate::error::internal)?;
        let mut data = Fields::new();
        for binding in &self.binding.fields {
            let column = self.column(binding)?;
            let field = self
                .resource
                .fields
                .iter()
                .find(|f| f.name == binding.field)
                .ok_or_else(|| crate::error::internal("Shop mapping field is missing"))?;
            let raw = row
                .data
                .get(&column.display_name)
                .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-d17373adba49"))?;
            let value = if raw.is_empty() && (field.nullable || !field.writable) {
                None
            } else {
                Some(match binding.conversion {
                    Conversion::Direct => match field.kind {
                        model::FieldKind::Boolean => match raw.as_str() { "true" | "t" => "true".into(), "false" | "f" => "false".into(), _ => return Err(crate::i18n::status(tonic::Code::DataLoss, "server-e319b2b1e440")) },
                        model::FieldKind::Timestamp => raw.parse::<jiff::Timestamp>().map_err(crate::error::internal)?.to_string(),
                        _ => raw.clone(),
                    },
                    Conversion::Cents => to_cents(raw, self.currency)?,
                    Conversion::RecordLink => {
                        let reference = field.reference.as_ref()
                            .ok_or_else(|| crate::error::internal("Shop link field has no reference"))?;
                        sqlx::query_scalar::<_, String>("SELECT shop_key FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND row_id = $3")
                        .bind(self.schema).bind(reference).bind(model::number(raw)?).fetch_optional(db).await.map_err(crate::error::internal)?
                        .ok_or_else(|| crate::i18n::status_args(
                            tonic::Code::FailedPrecondition,
                            "server-template-1b70909973d2",
                            &[("v0", format!("{}", reference))],
                        ))?
                    },
                })
            };
            data.insert(binding.field.clone(), value);
        }
        Ok((data, revision))
    }

    pub fn normalize(&self, data: &Fields) -> Result<Fields, Status> {
        let mut normalized = data.clone();
        for field in &self.resource.fields {
            let Some(Some(value)) = data.get(&field.name) else {
                continue;
            };
            let value = if value.is_empty() && field.nullable {
                None
            } else {
                Some(match field.kind {
                    model::FieldKind::Timestamp => value
                        .parse::<jiff::Timestamp>()
                        .map_err(crate::error::internal)?
                        .to_string(),
                    model::FieldKind::Integer => value
                        .parse::<i64>()
                        .map_err(crate::error::internal)?
                        .to_string(),
                    model::FieldKind::Boolean => value
                        .parse::<bool>()
                        .map_err(crate::error::internal)?
                        .to_string(),
                    model::FieldKind::Text => value.clone(),
                })
            };
            normalized.insert(field.name.clone(), value);
        }
        Ok(normalized)
    }

    pub async fn incoming(
        &self,
        db: &DatabaseContext,
        data: &Fields,
    ) -> Result<HashMap<String, CellWrite>, Status> {
        let mut result = HashMap::new();
        for binding in &self.binding.fields {
            let Some(value) = data.get(&binding.field) else {
                continue;
            };
            let column = self.column(binding)?;
            let field = self
                .resource
                .fields
                .iter()
                .find(|f| f.name == binding.field)
                .ok_or_else(|| crate::error::internal("Shop mapping field is missing"))?;
            let cell = match value {
                None => Cell::Empty,
                Some(value) => match binding.conversion {
                    // Instant columns take a zone-free time read in the write's
                    // time zone, which is UTC for shop data.
                    Conversion::Direct if field.kind == model::FieldKind::Timestamp => Cell::Temporal(value.parse::<jiff::Timestamp>()
                        .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-b5dd8c7e6522"))?.to_zoned(jiff::tz::TimeZone::UTC).datetime().to_string()),
                    // Other shop values are text, read as the column's type.
                    Conversion::Direct => Cell::parse(value, &column.field_type, column.currency.as_deref(), &column.display_name)?,
                    Conversion::Cents => Cell::Money(from_cents(value, self.currency)?),
                    Conversion::RecordLink => {
                        let reference = field.reference.as_ref()
                            .ok_or_else(|| crate::error::internal("Shop link field has no reference"))?;
                        Cell::Link {
                            id: sqlx::query_scalar::<_, i64>("SELECT row_id FROM shop_syncs WHERE schema_id = $1 AND resource = $2 AND shop_key = $3 AND row_id IS NOT NULL")
                                .bind(self.schema).bind(reference).bind(value).fetch_optional(db).await.map_err(crate::error::internal)?
                                .ok_or_else(|| crate::i18n::status_args(
                                    tonic::Code::FailedPrecondition,
                                    "server-template-c8f177e8969e",
                                    &[
                                        ("v0", format!("{}", reference)),
                                        ("v1", format!("{}", value)),
                                    ],
                                ))?,
                            version: None,
                        }
                    },
                },
            };
            let write = if self.overridable.contains(&column.physical_name) {
                CellWrite::manual(cell.to_proto())
            } else {
                cell.to_proto().into()
            };
            result.insert(column.display_name.clone(), write);
        }
        Ok(result)
    }

    pub async fn insert(
        &self,
        db: &DatabaseContext,
        profile: &str,
        actor: uuid::Uuid,
        key: uuid::Uuid,
        data: &Fields,
        indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
        options: Option<RowOptions>,
    ) -> Result<(i64, i64), Status> {
        use crate::tables_data::operations::post_table_data::post_table_data_idempotent_with_options_for_timezone;
        let row = post_table_data_idempotent_with_options_for_timezone(
            db,
            PostTableDataRequest {
                profile_name: profile.into(),
                table_name: self.table_name.clone(),
                data: self.incoming(db, data).await?,
            },
            options,
            actor,
            key,
            indexer,
            "UTC",
            None,
        )
        .await?;
        Ok((row.inserted_id, row.row_revision))
    }

    pub async fn update(
        &self,
        db: &DatabaseContext,
        profile: &str,
        actor: uuid::Uuid,
        id: i64,
        revision: i64,
        data: &Fields,
        indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
        options: Option<RowOptions>,
    ) -> Result<i64, Status> {
        let request = PutTableDataRequest {
            profile_name: profile.into(),
            table_name: self.table_name.clone(),
            id,
            expected_revision: revision,
            data: self.incoming(db, data).await?,
        };
        Ok(put_confirming(db, request, actor, indexer, options)
            .await?
            .row_revision)
    }
}

/// Check a binding against the shop's manifest and its ERP table: every field
/// row must name a shop field and a compatible column of the bound table. An
/// enabled binding must also map the fields the shop requires to create a
/// record. Returns the bound table's relation and columns.
pub(super) async fn check(
    connection: &mut PgConnection,
    schema: i64,
    currency: &'static rusty_money::iso::Currency,
    resource: &Resource,
    binding: &Binding,
) -> Result<(String, Vec<TableColumnMapping>), Status> {
    let source = table_source::load(&mut *connection, binding.table_id).await?;
    if source.schema_id != schema {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-797dfc79be11",
        ));
    }
    let own: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_definitions WHERE id = $1 AND table_name = ANY($2))",
    )
    .bind(binding.table_id)
    .bind(tables::ALL)
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if own {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-99a2baffba07",
        ));
    }
    let columns = load_table_column_mappings(&mut *connection, binding.table_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let mut names = HashSet::new();
    let mut ids = HashSet::new();
    for field in &binding.fields {
        if !names.insert(&field.field) || !ids.insert(field.column_id) {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-562ead4dfdf1"));
        }
        let source_field = resource
            .fields
            .iter()
            .find(|f| f.name == field.field)
            .ok_or_else(|| {
                let known: Vec<_> = resource.fields.iter().map(|f| f.name.as_str()).collect();
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-e79cd096ad3c",
                    &[
                        ("v0", format!("{}", resource.name)),
                        ("v1", format!("{}", field.field)),
                        ("v2", format!("{}", known.join(", "))),
                    ],
                )
            })?;
        let column = columns
            .iter()
            .find(|c| c.id == field.column_id)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-ebb3493c4f94",
                    &[("v0", format!("{}", field.field))],
                )
            })?;
        match field.conversion {
            Conversion::Direct => {
                let expected = match source_field.kind {
                    model::FieldKind::Text => "TEXT",
                    model::FieldKind::Integer => "BIGINT",
                    model::FieldKind::Boolean => "BOOLEAN",
                    model::FieldKind::Timestamp => "TIMESTAMPTZ",
                };
                if source_field.kind == model::FieldKind::Timestamp
                    && crate::column_types::temporal::TemporalType::try_from(&column.field_type)?
                        .precision()
                        != 6
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-ed01babd2b2f",
                    ));
                }
                // A shop id is a number of its own; a link to a received
                // record is mapped as a record link.
                let storage = Storage::of(&column.field_type);
                let compatible = match source_field.kind {
                    model::FieldKind::Text => storage == Some(Storage::Text),
                    model::FieldKind::Integer => {
                        matches!(storage, Some(Storage::BigInt | Storage::Integer))
                    }
                    model::FieldKind::Boolean => storage == Some(Storage::Boolean),
                    model::FieldKind::Timestamp => matches!(
                        storage,
                        Some(Storage::Temporal(temporal_type))
                            if temporal_type.kind() == TemporalKind::Instant
                    ),
                };
                if !compatible {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-bbce319c9faa",
                        &[
                            ("v0", format!("{}", field.field)),
                            ("v1", format!("{}", expected)),
                        ],
                    ));
                }
            }
            Conversion::Cents => {
                if !field.field.ends_with("_cents")
                    || column.currency.as_deref() != Some(currency.iso_alpha_code)
                    || !column.field_type.is_money()
                {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-82f3b783eda7",
                        &[("v0", format!("{}", currency.iso_alpha_code))],
                    ));
                }
            }
            Conversion::RecordLink => {
                let target = source_field.reference.as_ref().ok_or_else(|| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-209a08d7933f")
                })?;
                let expected_target = if *target == resource.name {
                    binding.table_id
                } else {
                    storage::bindings(&mut *connection, schema)
                        .await?
                        .into_iter()
                        .find(|b| &b.resource == target)
                        .ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::FailedPrecondition,
                                "server-template-a08bb1c377f5",
                                &[("v0", format!("{}", target))],
                            )
                        })?
                        .table_id
                };
                let target_id: Option<i64> = sqlx::query_scalar(
                    "SELECT linked_table_id FROM table_definition_links WHERE column_id = $1",
                )
                .bind(column.id)
                .fetch_optional(&mut *connection)
                .await
                .map_err(crate::error::internal)?;
                if target_id != Some(expected_target) {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-5acd0f32f658",
                    ));
                }
            }
        }
    }
    if binding.enabled {
        if binding.fields.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-5b011fab5e69",
            ));
        }
        // Records the ERP creates are sent with their writable fields only.
        let missing: Vec<_> = resource
            .fields
            .iter()
            .filter(|f| resource.create && f.required_on_create && f.writable)
            .filter(|f| !binding.fields.iter().any(|b| b.field == f.name))
            .map(|f| f.name.as_str())
            .collect();
        if !missing.is_empty() {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-ac0c7ca70db8",
                &[
                    ("v0", format!("{}", resource.name)),
                    ("v1", format!("{}", missing.join(", "))),
                ],
            ));
        }
    }
    Ok((source.relation, columns))
}

/// Write a row as the exchange: the server fills script-computed columns, and
/// a new version of a row other records link to is confirmed. The exchange
/// writes values the ERP has agreed to take from the shop, so it gives the
/// confirmation a person would give in the record form.
pub(super) async fn put_confirming(
    db: &DatabaseContext,
    request: PutTableDataRequest,
    actor: uuid::Uuid,
    indexer: &tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    options: Option<RowOptions>,
) -> Result<common::proto::kompress::tables_data::PutTableDataResponse, Status> {
    use crate::tables_data::operations::put_table_data::put_table_data_with_confirmation_for_timezone as put;
    match put(db, request.clone(), indexer, "UTC", None, false, Vec::new(), options.clone(), Some(actor)).await {
        Err(error)
            if error
                .metadata()
                .get(common::grpc_error::ERROR_REASON_METADATA_KEY)
                .is_some_and(|reason| {
                    reason == common::grpc_error::VERSIONED_UPDATE_CONFIRMATION_REASON
                }) =>
        {
            let affected = error
                .metadata()
                .get(common::grpc_error::AFFECTED_PROFILES_METADATA_KEY)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .split(',')
                .filter(|profile| !profile.is_empty())
                .map(str::to_string)
                .collect();
            put(db, request, indexer, "UTC", None, true, affected, options, Some(actor)).await
        }
        result => result,
    }
}

/// A shop amount in the minor units of the shop currency.
fn from_cents(value: &str, currency: &'static rusty_money::iso::Currency) -> Result<IsoMoney, Status> {
    let cents = value
        .parse::<i64>()
        .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-7ce5d20ff3ef"))?;
    IsoMoney::try_from_minor(cents, currency).map_err(crate::error::money)
}

fn to_cents(value: &str, currency: &'static rusty_money::iso::Currency) -> Result<String, Status> {
    let amount = money(value, currency.iso_alpha_code)?;
    let invalid = || {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-0d20e4bf7949",
            &[("v0", format!("{}", currency.iso_alpha_code))],
        )
    };
    if amount.is_negative() {
        return Err(invalid());
    }
    match amount.try_to_minor_units() {
        Ok(cents) => Ok(cents.to_string()),
        Err(rusty_money::MoneyError::Overflow) => {
            Err(crate::i18n::status(tonic::Code::OutOfRange, "server-f16830a382bb"))
        }
        Err(_) => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn money_conversion_is_exact_and_never_rounds_silently() {
        let eur = rusty_money::iso::EUR;
        assert_eq!(super::to_cents("12.34", eur).unwrap(), "1234");
        assert_eq!(
            super::to_cents("90071992547409.93", eur).unwrap(),
            "9007199254740993"
        );
        assert!(super::to_cents("1.001", eur).is_err());
        assert!(super::to_cents("-1", eur).is_err());
        assert_eq!(super::to_cents("1234", rusty_money::iso::JPY).unwrap(), "1234");
        assert_eq!(crate::column_types::money::money_text(&super::from_cents("1234", eur).unwrap()), "12.34");
        assert_eq!(crate::column_types::money::money_text(&super::from_cents("1234", rusty_money::iso::JPY).unwrap()), "1234");
        assert!(super::from_cents("12.34", eur).is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn binding_survives_alias_changes_and_import_retries(pool: sqlx::PgPool) {
        use super::*;
        use common::proto::kompress::table_definition::{
            ColumnDefinition, ColumnPresentation, PostTableDefinitionRequest,
            SetColumnPresentationRequest,
        };
        crate::db::migrate(&pool).await.unwrap();
        let schema: i64 =
            sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('eshop_mapping') RETURNING id")
                .fetch_one(&pool)
                .await
                .unwrap();
        let db = DatabaseContext::uncached(pool.clone());
        crate::table_definition::post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: "eshop_mapping".into(),
                table_name: "products".into(),
                columns: vec![
                    ColumnDefinition {
                        name: "Shop identity".into(),
                        field_type: "bigint".into(),
                        ..Default::default()
                    },
                    ColumnDefinition {
                        name: "Title".into(),
                        field_type: "text".into(),
                        ..Default::default()
                    },
                    ColumnDefinition {
                        name: "Price".into(),
                        field_type: "money".into(),
                        currency: "EUR".into(),
                        ..Default::default()
                    },
                    ColumnDefinition {
                        name: "Shop time".into(),
                        field_type: "instant(6)".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let (table, version): (i64, i64) = sqlx::query_as("SELECT id, row_revision FROM active_table_definitions WHERE schema_id = $1 AND table_name = 'products'")
            .bind(schema).fetch_one(&pool).await.unwrap();
        let columns = load_table_column_mappings(&pool, table, &[]).await.unwrap();
        let resource = Resource {
            name: "products".into(),
            create: true,
            delete: true,
            link: false,
            keys: vec!["id".into()],
            fields: vec![
                model::Field {
                    name: "id".into(),
                    kind: model::FieldKind::Integer,
                    writable: false,
                    nullable: false,
                    required_on_create: false,
                    reference: None,
                },
                model::Field {
                    name: "name".into(),
                    kind: model::FieldKind::Text,
                    writable: true,
                    nullable: false,
                    required_on_create: true,
                    reference: None,
                },
                model::Field {
                    name: "price_cents".into(),
                    kind: model::FieldKind::Integer,
                    writable: true,
                    nullable: false,
                    required_on_create: true,
                    reference: None,
                },
                model::Field {
                    name: "updated_at".into(),
                    kind: model::FieldKind::Timestamp,
                    writable: false,
                    nullable: false,
                    required_on_create: false,
                    reference: None,
                },
            ],
        };
        let binding = Binding {
            id: 0,
            resource: "products".into(),
            table_id: table,
            enabled: true,
            fields: [
                ("id", "Shop identity", Conversion::Direct),
                ("name", "Title", Conversion::Direct),
                ("price_cents", "Price", Conversion::Cents),
                ("updated_at", "Shop time", Conversion::Direct),
            ]
            .into_iter()
            .map(|(field, alias, conversion)| FieldBinding {
                field: field.into(),
                column_id: columns
                    .iter()
                    .find(|c| c.display_name == alias)
                    .unwrap()
                    .id,
                conversion,
            })
            .collect(),
        };
        crate::table_definition::set_column_presentation(
            &db,
            SetColumnPresentationRequest {
                profile_name: "eshop_mapping".into(),
                table_name: "products".into(),
                expected_row_version: version,
                columns: columns
                    .iter()
                    .map(|c| ColumnPresentation {
                        column_id: c.id,
                        alias: if c.display_name == "Title" {
                            "Customer title".into()
                        } else {
                            c.display_name.clone()
                        },
                    })
                    .collect(),
            },
        )
        .await
        .unwrap();
        let map = Mapping::load(&db, schema, rusty_money::iso::EUR, &resource, binding)
            .await
            .unwrap();
        let data = Fields::from([
            ("id".into(), Some("9007199254740993".into())),
            ("name".into(), Some("Exact item".into())),
            ("price_cents".into(), Some("12345".into())),
            (
                "updated_at".into(),
                Some("2026-10-04T12:34:56.123456Z".into()),
            ),
        ]);
        let incoming = map.incoming(&db, &data).await.unwrap();
        assert!(incoming.contains_key("Customer title"));
        assert!(!incoming.contains_key("Title"));
        let (sender, _receiver) = tokio::sync::mpsc::channel(64);
        let actor = uuid::Uuid::new_v4();
        let request = uuid::Uuid::new_v4();
        let first = map
            .insert(&db, "eshop_mapping", actor, request, &data, &sender, None)
            .await
            .unwrap();
        let retry = map
            .insert(&db, "eshop_mapping", actor, request, &data, &sender, None)
            .await
            .unwrap();
        assert_eq!(first, retry);
        let (received, revision) = map.read(&db, "eshop_mapping", first.0).await.unwrap();
        assert_eq!(received, data);
        assert_eq!(
            map.existing_row(&db, "9007199254740993").await.unwrap(),
            Some(first.0)
        );
        let patch = Fields::from([("name".into(), Some("Changed".into()))]);
        let next = map
            .update(
                &db,
                "eshop_mapping",
                actor,
                first.0,
                revision,
                &patch,
                &sender,
                None,
            )
            .await
            .unwrap();
        assert!(next > revision);
        assert!(
            map.update(
                &db,
                "eshop_mapping",
                actor,
                first.0,
                revision,
                &patch,
                &sender,
                None
            )
            .await
            .is_err()
        );
    }
}
