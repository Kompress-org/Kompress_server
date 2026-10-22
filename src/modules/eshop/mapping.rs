use common::field_type::{
    AccountingField, BankReconciliationField, EshopField, ExchangeRatesField, FieldType,
    InventoryField, PostingTemplateField, PricingField, SalesField,
};
use super::{
    model::{self, Binding, Conversion, FieldBinding, Fields, Resource},
    storage, tables,
};
use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    table_source,
};
use crate::column_types::money::{IsoMoney, money, money_text};
use crate::db::DatabaseContext;
use common::proto::komp_ac::tables_data::{
    GetTableDataRequest, PostTableDataRequest, PutTableDataRequest,
};
use prost_types::{Value, value::Kind};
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
}

fn direct_field_kind(field_type: &FieldType) -> Option<model::FieldKind> {
    use model::FieldKind;

    match field_type {
        FieldType::Text
        | FieldType::Phone
        | FieldType::PhoneExtension
        | FieldType::PhoneType
        | FieldType::PhoneCountry
        | FieldType::Iban
        | FieldType::IbanCountry
        | FieldType::IbanBban
        | FieldType::IbanBankIdentifier
        | FieldType::IbanBranchIdentifier
        | FieldType::CreditCard
        | FieldType::EmailAddress
        | FieldType::Gtin8
        | FieldType::Gtin12
        | FieldType::Gtin13
        | FieldType::Gtin14 => Some(FieldKind::Text),
        FieldType::PhoneCallingCode | FieldType::Int | FieldType::BigInt | FieldType::Link(_) => {
            Some(FieldKind::Integer)
        }
        FieldType::Boolean => Some(FieldKind::Boolean),
        FieldType::Instant(_) => Some(FieldKind::Timestamp),
        FieldType::Money | FieldType::Numeric | FieldType::Date | FieldType::Period
        | FieldType::RawDateTime(_) | FieldType::Time(_) | FieldType::Duration(_) => None,
        FieldType::Accounting(kind) => match kind {
            AccountingField::Account
            | AccountingField::TableRef
            | AccountingField::ColumnRef
            | AccountingField::InventoryAccountRef => Some(FieldKind::Integer),
            AccountingField::AccountGroup
            | AccountingField::BalanceSide
            | AccountingField::StatementClass
            | AccountingField::AccountCurrency
            | AccountingField::RevaluationMode
            | AccountingField::RevaluationAdjustment
            | AccountingField::RevaluationGain
            | AccountingField::RevaluationLoss
            | AccountingField::RevaluationPolicy
            | AccountingField::RevaluationSource
            | AccountingField::RevaluationPeriod
            | AccountingField::PaymentMethod
            | AccountingField::InventoryAccountingEffect
            | AccountingField::InventoryRecognitionTrigger
            | AccountingField::CarryForwardLineKind
            | AccountingField::CarryForwardGroupBy
            | AccountingField::CarryForwardTake
            | AccountingField::CarryForwardWhen
            | AccountingField::CarryForwardTargetMode
            | AccountingField::CarryForwardAttribute
            | AccountingField::CarryForwardOperator => Some(FieldKind::Text),
            AccountingField::Accounting => None,
        },
        FieldType::BankReconciliation(kind) => match kind {
            BankReconciliationField::TableRef
            | BankReconciliationField::ColumnRef => Some(FieldKind::Integer),
            BankReconciliationField::Bank
            | BankReconciliationField::SourceKind
            | BankReconciliationField::Flow => Some(FieldKind::Text),
        },
        FieldType::Eshop(kind) => match kind {
            EshopField::TableRef
            | EshopField::ColumnRef => Some(FieldKind::Integer),
            EshopField::Conversion => Some(FieldKind::Text),
        },
        FieldType::ExchangeRates(kind) => match kind {
            ExchangeRatesField::Source
            | ExchangeRatesField::Currency => Some(FieldKind::Text),
        },
        FieldType::Inventory(kind) => match kind {
            InventoryField::TableRef
            | InventoryField::ColumnRef => Some(FieldKind::Integer),
            InventoryField::CostingPolicy
            | InventoryField::TemporalPrecision
            | InventoryField::ProvisionalClosure
            | InventoryField::ClosedPeriodTreatment
            | InventoryField::PostingTrigger
            | InventoryField::AmountSemantics
            | InventoryField::Ownership
            | InventoryField::BindingEffect => Some(FieldKind::Text),
        },
        FieldType::PostingTemplates(kind) => match kind {
            PostingTemplateField::TableRef
            | PostingTemplateField::ColumnRef => Some(FieldKind::Integer),
            PostingTemplateField::InputKind
            | PostingTemplateField::Side => Some(FieldKind::Text),
        },
        FieldType::Pricing(kind) => match kind {
            PricingField::TableRef
            | PricingField::ColumnRef => Some(FieldKind::Integer),
            PricingField::Publication
            | PricingField::SelectionStrategy
            | PricingField::MissingPolicy
            | PricingField::ManualPolicy
            | PricingField::Rounding
            | PricingField::Origin => Some(FieldKind::Text),
        },
        FieldType::Sales(kind) => match kind {
            SalesField::TableRef
            | SalesField::ColumnRef => Some(FieldKind::Integer),
            SalesField::DocumentKind => Some(FieldKind::Text),
        },
    }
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
        Ok(Self {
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
            .ok_or_else(|| Status::failed_precondition("Bound column no longer exists"))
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
            return Err(Status::aborted(
                "Several ERP records have this shop ID; correct the duplicate identifiers",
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
            .ok_or_else(|| Status::data_loss("ERP row has no revision"))?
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
                .unwrap();
            let raw = row
                .data
                .get(&column.display_name)
                .ok_or_else(|| Status::data_loss("ERP response omitted a bound column"))?;
            let value = if raw.is_empty() && (field.nullable || !field.writable) {
                None
            } else {
                Some(match binding.conversion {
                    Conversion::Direct => match field.kind {
                        model::FieldKind::Boolean => match raw.as_str() { "true" | "t" => "true".into(), "false" | "f" => "false".into(), _ => return Err(Status::data_loss("Invalid ERP boolean")) },
                        model::FieldKind::Timestamp => raw.parse::<jiff::Timestamp>().map_err(crate::error::internal)?.to_string(),
                        _ => raw.clone(),
                    },
                    Conversion::Cents => to_cents(raw, self.currency)?,
                    Conversion::RecordLink => sqlx::query_scalar::<_, String>("SELECT shop_key FROM eshop_records WHERE schema_id = $1 AND resource = $2 AND row_id = $3")
                        .bind(self.schema).bind(field.reference.as_ref().unwrap()).bind(model::number(raw)?).fetch_optional(db).await.map_err(crate::error::internal)?
                        .ok_or_else(|| Status::failed_precondition(format!("Publish the linked {} record first", field.reference.as_ref().unwrap())))?,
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
    ) -> Result<HashMap<String, Value>, Status> {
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
                .unwrap();
            let kind = match value {
                None => Kind::NullValue(0),
                Some(value) => {
                    let value = match binding.conversion {
                        // Instant columns take a zone-free time read in the write's
                        // time zone, which is UTC for shop data.
                        Conversion::Direct if field.kind == model::FieldKind::Timestamp => value.parse::<jiff::Timestamp>()
                            .map_err(|_| Status::data_loss("Invalid shop timestamp"))?.to_zoned(jiff::tz::TimeZone::UTC).datetime().to_string(),
                        Conversion::Direct => value.clone(),
                        Conversion::Cents => from_cents(value, self.currency)?,
                        Conversion::RecordLink => sqlx::query_scalar::<_, i64>("SELECT row_id FROM eshop_records WHERE schema_id = $1 AND resource = $2 AND shop_key = $3 AND row_id IS NOT NULL")
                            .bind(self.schema).bind(field.reference.as_ref().unwrap()).bind(value).fetch_optional(db).await.map_err(crate::error::internal)?
                            .ok_or_else(|| Status::failed_precondition(format!("Receive linked {} record {} first", field.reference.as_ref().unwrap(), value)))?.to_string(),
                    };
                    match column.field_type {
                        FieldType::Boolean => Kind::BoolValue(
                            value
                                .parse()
                                .map_err(|_| Status::invalid_argument("Invalid shop boolean"))?,
                        ),
                        FieldType::PhoneCallingCode | FieldType::Int => Kind::NumberValue(value.parse::<i32>().map_err(|_| {
                            Status::out_of_range("Shop integer exceeds ERP column range")
                        })? as f64),
                        _ => Kind::StringValue(value),
                    }
                }
            };
            result.insert(column.display_name.clone(), Value { kind: Some(kind) });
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
    ) -> Result<(i64, i64), Status> {
        // The exchange has no script runtime; the server fills computed columns.
        let row = crate::tables_data::operations::post_table_data_server_computed(
            db,
            PostTableDataRequest {
                profile_name: profile.into(),
                table_name: self.table_name.clone(),
                data: self.incoming(db, data).await?,
            },
            actor,
            key,
            indexer,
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
    ) -> Result<i64, Status> {
        let request = PutTableDataRequest {
            profile_name: profile.into(),
            table_name: self.table_name.clone(),
            id,
            expected_revision: revision,
            data: self.incoming(db, data).await?,
        };
        Ok(put_confirming(db, request, actor, indexer)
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
        return Err(Status::invalid_argument(
            "Binding table belongs to another profile",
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
        return Err(Status::invalid_argument(
            "Bind a business table, not an eshop table",
        ));
    }
    let columns = load_table_column_mappings(&mut *connection, binding.table_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let mut names = HashSet::new();
    let mut ids = HashSet::new();
    for field in &binding.fields {
        if !names.insert(&field.field) || !ids.insert(field.column_id) {
            return Err(Status::invalid_argument("Duplicate eshop field binding"));
        }
        let source_field = resource
            .fields
            .iter()
            .find(|f| f.name == field.field)
            .ok_or_else(|| {
                let known: Vec<_> = resource.fields.iter().map(|f| f.name.as_str()).collect();
                Status::invalid_argument(format!(
                    "The shop's {} have no field {}; choose one of: {}",
                    resource.name,
                    field.field,
                    known.join(", ")
                ))
            })?;
        let column = columns
            .iter()
            .find(|c| c.id == field.column_id)
            .ok_or_else(|| {
                Status::invalid_argument(format!(
                    "The column mapped to {} is not in the bound table",
                    field.field
                ))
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
                    return Err(Status::invalid_argument(
                        "Shop timestamps require an instant(6) column to preserve microseconds",
                    ));
                }
                if direct_field_kind(&column.field_type) != Some(source_field.kind.clone()) {
                    return Err(Status::invalid_argument(format!(
                        "{} requires a compatible {} column",
                        field.field, expected
                    )));
                }
            }
            Conversion::Cents => {
                if !field.field.ends_with("_cents")
                    || column.currency.as_deref() != Some(currency.iso_alpha_code)
                    || !column.field_type.is_money()
                {
                    return Err(Status::invalid_argument(format!(
                        "Cent conversion requires a {} money column",
                        currency.iso_alpha_code
                    )));
                }
            }
            Conversion::RecordLink => {
                let target = source_field.reference.as_ref().ok_or_else(|| {
                    Status::invalid_argument("This field is not a record reference")
                })?;
                let expected_target = if *target == resource.name {
                    binding.table_id
                } else {
                    storage::bindings(&mut *connection, schema)
                        .await?
                        .into_iter()
                        .find(|b| &b.resource == target)
                        .ok_or_else(|| {
                            Status::failed_precondition(format!(
                                "Bind an ERP table for {target} first"
                            ))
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
                    return Err(Status::invalid_argument(
                        "Link target does not match the resource binding",
                    ));
                }
            }
        }
    }
    if binding.enabled {
        if binding.fields.is_empty() {
            return Err(Status::failed_precondition(
                "Map at least one shop field before enabling the binding",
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
            return Err(Status::failed_precondition(format!(
                "The shop needs these {} fields to create a record; map them before enabling the binding: {}",
                resource.name,
                missing.join(", ")
            )));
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
) -> Result<common::proto::komp_ac::tables_data::PutTableDataResponse, Status> {
    use crate::tables_data::operations::put_table_data_server_computed as put;
    match put(db, request.clone(), actor, indexer, false, Vec::new()).await {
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
            put(db, request, actor, indexer, true, affected).await
        }
        result => result,
    }
}

/// A shop amount in the minor units of the shop currency.
fn from_cents(value: &str, currency: &'static rusty_money::iso::Currency) -> Result<String, Status> {
    let cents = value
        .parse::<i64>()
        .map_err(|_| Status::data_loss("Invalid shop money"))?;
    let money = IsoMoney::try_from_minor(cents, currency).map_err(crate::error::money)?;
    Ok(money_text(&money))
}

fn to_cents(value: &str, currency: &'static rusty_money::iso::Currency) -> Result<String, Status> {
    let amount = money(value, currency.iso_alpha_code)?;
    let invalid = || {
        Status::invalid_argument(format!(
            "Shop prices must be nonnegative exact {} cents",
            currency.iso_alpha_code
        ))
    };
    if amount.is_negative() {
        return Err(invalid());
    }
    match amount.try_to_minor_units() {
        Ok(cents) => Ok(cents.to_string()),
        Err(rusty_money::MoneyError::Overflow) => {
            Err(Status::out_of_range("Price exceeds shop range"))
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
        assert_eq!(super::from_cents("1234", eur).unwrap(), "12.34");
        assert_eq!(super::from_cents("1234", rusty_money::iso::JPY).unwrap(), "1234");
        assert!(super::from_cents("12.34", eur).is_err());
    }

    #[sqlx::test(migrations = false)]
    async fn binding_survives_alias_changes_and_import_retries(pool: sqlx::PgPool) {
        use super::*;
        use common::proto::komp_ac::table_definition::{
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
        let (table, version): (i64, i64) = sqlx::query_as("SELECT id, row_revision FROM table_definitions WHERE schema_id = $1 AND table_name = 'products'")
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
            .insert(&db, "eshop_mapping", actor, request, &data, &sender)
            .await
            .unwrap();
        let retry = map
            .insert(&db, "eshop_mapping", actor, request, &data, &sender)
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
                &sender
            )
            .await
            .is_err()
        );
    }
}
