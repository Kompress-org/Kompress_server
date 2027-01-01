use crate::analytics::catalog::AnalyticsTableMetadata;
use crate::analytics::engine::PreparedAnalyticsQuery;
use crate::analytics::error::AnalyticsError;
use crate::analytics::runtime::AnalyticsRuntime;
use crate::auth::rbac;
use common::field_type::{FieldPrecision, FieldType};
use common::proto::kompress::analytics::analytics_service_server::AnalyticsService;
use common::proto::kompress::analytics::analytics_value::Kind;
use common::proto::kompress::analytics::{
    AnalyticsCatalogColumn, AnalyticsResultBatch, AnalyticsResultColumn, AnalyticsResultRow,
    AnalyticsTable, AnalyticsTableLink, AnalyticsValue, ExecuteAnalyticsQueryRequest,
    GetAnalyticsCatalogRequest, GetAnalyticsCatalogResponse,
};
use common::iso_money::{IsoMoney, format_decimal, money_to_proto};
use datafusion::arrow::array::{
    Array, BinaryArray, BooleanArray, Decimal128Array, Decimal256Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use prost::Message;
use prost_types::NullValue;
use rust_decimal::Decimal;
use rusty_money::iso;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

const RESULT_CHANNEL_CAPACITY: usize = 2;
const MAX_CELL_BYTES: usize = 1024 * 1024;
const MAX_RESULT_BATCH_BYTES: usize = 2 * 1024 * 1024;
const MAX_RESULT_BATCH_ROWS: usize = 256;

/// gRPC transport adapter for the shared internal analytics API.
///
/// In-process consumers should use [`AnalyticsRuntime`] directly instead of
/// creating a generated gRPC client or converting Arrow results to protobuf.
#[derive(Clone)]
pub struct AnalyticsServiceImpl {
    pub(crate) runtime: AnalyticsRuntime,
}

impl AnalyticsServiceImpl {
    pub fn new(runtime: AnalyticsRuntime) -> Self {
        Self { runtime }
    }

    /// The catalog a role may actually see. A missing profile is reported as
    /// missing; a profile whose tables are all out of reach is reported as a
    /// refusal, naming the role, so neither case is left to guesswork.
    pub(crate) async fn readable_catalog(
        &self,
        role: &str,
        profile_name: &str,
    ) -> Result<Vec<AnalyticsTableMetadata>, Status> {
        let tables = self
            .runtime
            .catalog(profile_name)
            .await
            .map_err(analytics_status)?;
        let readable = self.readable_tables(role, profile_name, tables).await?;

        if readable.is_empty() {
            return Err(crate::i18n::status_args(
                tonic::Code::PermissionDenied,
                "server-template-5a31387d5e68",
                &[
                    ("v0", format!("{}", role)),
                    ("v1", format!("{}", profile_name)),
                ],
            ));
        }
        Ok(readable)
    }

    /// Narrows a profile catalog to the tables a role may read. Analytics has
    /// no permissions of its own: it can show exactly what its caller could
    /// have read row by row, and nothing more.
    async fn readable_tables(
        &self,
        role: &str,
        profile_name: &str,
        tables: Vec<AnalyticsTableMetadata>,
    ) -> Result<Vec<AnalyticsTableMetadata>, Status> {
        let pool = self.runtime.db_pool();
        let mut readable = Vec::with_capacity(tables.len());
        for table in tables {
            if rbac::may_read_table(pool, role, profile_name, &table.table_name).await? {
                readable.push(table);
            }
        }
        Ok(readable)
    }
}

#[tonic::async_trait]
impl AnalyticsService for AnalyticsServiceImpl {
    type ExecuteAnalyticsQueryStream = ReceiverStream<Result<AnalyticsResultBatch, Status>>;

    async fn get_analytics_catalog(
        &self,
        request: Request<GetAnalyticsCatalogRequest>,
    ) -> Result<Response<GetAnalyticsCatalogResponse>, Status> {
        let role = rbac::role_of(self.runtime.db_pool(), &request).await?;
        let request = request.into_inner();
        let tables = self.readable_catalog(&role, &request.profile_name).await?;
        let response_tables = tables.iter().map(catalog_table).collect();

        Ok(Response::new(GetAnalyticsCatalogResponse {
            profile_name: request.profile_name,
            tables: response_tables,
        }))
    }

    async fn execute_analytics_query(
        &self,
        request: Request<ExecuteAnalyticsQueryRequest>,
    ) -> Result<Response<Self::ExecuteAnalyticsQueryStream>, Status> {
        let role = rbac::role_of(self.runtime.db_pool(), &request).await?;
        let request = request.into_inner();
        let tables = self.readable_catalog(&role, &request.profile_name).await?;
        let prepared = self
            .runtime
            .execute_with_catalog(
                &request.profile_name,
                &tables,
                &request.sql,
                request.max_rows,
            )
            .await
            .map_err(analytics_status)?;
        let (sender, receiver) = mpsc::channel(RESULT_CHANNEL_CAPACITY);

        tokio::spawn(async move {
            stream_query(prepared, sender).await;
        });

        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

pub(crate) fn analytics_status(error: AnalyticsError) -> Status {
    let message = error.to_string();
    match error {
        AnalyticsError::InvalidArgument(_) => Status::invalid_argument(message),
        AnalyticsError::PermissionDenied(_) => Status::permission_denied(message),
        AnalyticsError::NotFound(_) => Status::not_found(message),
        AnalyticsError::FailedPrecondition(_) => Status::failed_precondition(message),
        AnalyticsError::Unavailable(_) => crate::error::unavailable(message),
        AnalyticsError::DeadlineExceeded(_) => crate::error::deadline_exceeded(message),
        AnalyticsError::Internal(_) => crate::error::internal(message),
        AnalyticsError::Catalog(error) => crate::error::from_error(error.as_ref()),
    }
}

fn catalog_table(table: &AnalyticsTableMetadata) -> AnalyticsTable {
    let mut columns = Vec::with_capacity(table.columns.len() + 2);
    columns.push(system_column("id", FieldType::BigInt));
    columns.extend(table.columns.iter().map(|column| AnalyticsCatalogColumn {
        name: column.display_name.clone(),
        field_type: column.field_type.to_string(),
        is_system: false,
        rounding: column.rounding.into(),
        currency: currency_code(column.currency),
    }));
    columns.push(system_column("created_at", FieldType::Instant(FieldPrecision::ZERO)));

    AnalyticsTable {
        table_definition_id: table.id,
        name: table.table_name.clone(),
        columns,
        links: table
            .links
            .iter()
            .map(|link| AnalyticsTableLink {
                source_column: link.display_name.clone(),
                linked_table: link.linked_table.clone(),
                // Whether a link must be filled in is a validation rule now, so
                // a link never forces an inner join on its own.
                required: false,
            })
            .collect(),
        excluded_money_columns: table.excluded_money_columns.clone(),
    }
}

fn system_column(name: &str, field_type: FieldType) -> AnalyticsCatalogColumn {
    AnalyticsCatalogColumn {
        name: name.to_string(),
        field_type: field_type.to_string(),
        is_system: true,
        rounding: common::money::MoneyRounding::None.into(),
        currency: None,
    }
}

pub(crate) async fn stream_query(
    mut prepared: PreparedAnalyticsQuery,
    sender: mpsc::Sender<Result<AnalyticsResultBatch, Status>>,
) {
    let started = Instant::now();
    let columns = prepared
        .columns()
        .iter()
        .map(|column| AnalyticsResultColumn {
            name: column.name.clone(),
            data_type: column.data_type.clone(),
            currency: currency_code(column.currency),
        })
        .collect::<Vec<_>>();
    let currencies = prepared
        .columns()
        .iter()
        .map(|column| column.currency)
        .collect::<Vec<_>>();
    let mut sent_columns = false;
    let mut row_count = 0usize;

    loop {
        let batch = match prepared.next_batch().await {
            Ok(Some(batch)) => batch,
            Ok(None) => break,
            Err(error) => {
                let _ = sender.send(Err(analytics_status(error))).await;
                return;
            }
        };
        let rows_to_send = batch.num_rows();

        let mut rows = Vec::with_capacity(rows_to_send.min(MAX_RESULT_BATCH_ROWS));
        let mut rows_bytes = 0usize;
        for row_index in 0..rows_to_send {
            let mut values = Vec::with_capacity(batch.num_columns());
            for (array, currency) in batch.columns().iter().zip(&currencies) {
                match analytics_value(array.as_ref(), row_index, *currency) {
                    Ok(value) => values.push(value),
                    Err(status) => {
                        let _ = sender.send(Err(status)).await;
                        return;
                    }
                }
            }
            let row = AnalyticsResultRow { values };
            let row_bytes = row.encoded_len();
            if row_bytes > MAX_RESULT_BATCH_BYTES {
                let _ = sender
                    .send(Err(crate::i18n::status_args(
                        tonic::Code::ResourceExhausted,
                        "server-template-3ba09ad0ed94",
                        &[("v0", format!("{}", MAX_RESULT_BATCH_BYTES))],
                    )))
                    .await;
                return;
            }
            if !rows.is_empty()
                && (rows.len() >= MAX_RESULT_BATCH_ROWS
                    || rows_bytes.saturating_add(row_bytes) > MAX_RESULT_BATCH_BYTES)
            {
                if !send_data_batch(
                    &sender,
                    &columns,
                    &mut sent_columns,
                    &mut row_count,
                    std::mem::take(&mut rows),
                    started,
                )
                .await
                {
                    return;
                }
                rows_bytes = 0;
            }
            rows_bytes = rows_bytes.saturating_add(row_bytes);
            rows.push(row);
        }
        if !rows.is_empty()
            && !send_data_batch(
                &sender,
                &columns,
                &mut sent_columns,
                &mut row_count,
                rows,
                started,
            )
            .await
        {
            return;
        }
    }

    let truncated = prepared.truncated();
    let final_columns = if sent_columns { Vec::new() } else { columns };
    let _ = sender
        .send(Ok(AnalyticsResultBatch {
            columns: final_columns,
            rows: Vec::new(),
            is_final: true,
            truncated,
            row_count: row_count as u64,
            elapsed_ms: started.elapsed().as_millis() as u64,
        }))
        .await;
}

async fn send_data_batch(
    sender: &mpsc::Sender<Result<AnalyticsResultBatch, Status>>,
    columns: &[AnalyticsResultColumn],
    sent_columns: &mut bool,
    row_count: &mut usize,
    rows: Vec<AnalyticsResultRow>,
    started: Instant,
) -> bool {
    *row_count += rows.len();
    let batch_columns = if *sent_columns {
        Vec::new()
    } else {
        *sent_columns = true;
        columns.to_vec()
    };
    sender
        .send(Ok(AnalyticsResultBatch {
            columns: batch_columns,
            rows,
            is_final: false,
            truncated: false,
            row_count: *row_count as u64,
            elapsed_ms: started.elapsed().as_millis() as u64,
        }))
        .await
        .is_ok()
}

/// One result cell. A decimal is money when its column has a currency, and a
/// plain number otherwise.
fn analytics_value(
    array: &dyn Array,
    row: usize,
    currency: Option<&'static iso::Currency>,
) -> Result<AnalyticsValue, Status> {
    if array.is_null(row) {
        return Ok(AnalyticsValue {
            kind: Some(Kind::NullValue(NullValue::NullValue as i32)),
        });
    }

    let kind = match array.data_type() {
        DataType::Boolean => Kind::BoolValue(typed::<BooleanArray>(array)?.value(row)),
        DataType::Int8 => Kind::Int64Value(typed::<Int8Array>(array)?.value(row) as i64),
        DataType::Int16 => Kind::Int64Value(typed::<Int16Array>(array)?.value(row) as i64),
        DataType::Int32 => Kind::Int64Value(typed::<Int32Array>(array)?.value(row) as i64),
        DataType::Int64 => Kind::Int64Value(typed::<Int64Array>(array)?.value(row)),
        DataType::UInt8 => Kind::Uint64Value(typed::<UInt8Array>(array)?.value(row) as u64),
        DataType::UInt16 => Kind::Uint64Value(typed::<UInt16Array>(array)?.value(row) as u64),
        DataType::UInt32 => Kind::Uint64Value(typed::<UInt32Array>(array)?.value(row) as u64),
        DataType::UInt64 => Kind::Uint64Value(typed::<UInt64Array>(array)?.value(row)),
        DataType::Float32 | DataType::Float64 => {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-993732a38975"));
        }
        DataType::Decimal128(_, scale) => {
            decimal_kind(typed::<Decimal128Array>(array)?.value(row), *scale, currency)?
        }
        DataType::Decimal256(_, scale) => {
            let value = typed::<Decimal256Array>(array)?
                .value(row)
                .to_i128()
                .ok_or_else(|| crate::error::internal("Decimal result out of range"))?;
            decimal_kind(value, *scale, currency)?
        }
        DataType::Utf8 => checked_string(typed::<StringArray>(array)?.value(row))?,
        DataType::LargeUtf8 => checked_string(typed::<LargeStringArray>(array)?.value(row))?,
        DataType::Binary => checked_bytes(typed::<BinaryArray>(array)?.value(row))?,
        DataType::LargeBinary => checked_bytes(typed::<LargeBinaryArray>(array)?.value(row))?,
        _ => checked_string(&array_value_to_string(array, row).map_err(|error| {
            crate::error::internal(format!("Result conversion failed: {}", error))
        })?)?,
    };
    Ok(AnalyticsValue { kind: Some(kind) })
}

fn decimal_kind(
    value: i128,
    scale: i8,
    currency: Option<&'static iso::Currency>,
) -> Result<Kind, Status> {
    let amount = arrow_decimal(value, scale)?;
    Ok(match currency {
        Some(currency) => {
            Kind::MoneyValue(money_to_proto(&IsoMoney::from_decimal(amount, currency)))
        }
        None => Kind::StringValue(format_decimal(&amount)),
    })
}

/// A currency as the wire spells it: its ISO code, or absent for no currency.
fn currency_code(currency: Option<&'static iso::Currency>) -> Option<String> {
    currency.map(|c| c.iso_alpha_code.to_string())
}

/// An Arrow decimal without the zeros Arrow pads to its column's scale:
/// Postgres `NUMERIC` arrives with 20 decimals, so `10.5` is
/// `10.50000000000000000000`. Dropping them first also keeps large amounts
/// within `Decimal`'s range.
fn arrow_decimal(mut value: i128, scale: i8) -> Result<Decimal, Status> {
    let out_of_range = || crate::error::internal("Decimal result out of range");
    let mut scale = i32::from(scale);
    while scale < 0 {
        value = value.checked_mul(10).ok_or_else(out_of_range)?;
        scale += 1;
    }
    while scale > 0 && value % 10 == 0 {
        value /= 10;
        scale -= 1;
    }
    Decimal::try_from_i128_with_scale(value, scale as u32).map_err(|_| out_of_range())
}

fn typed<T: Array + 'static>(array: &dyn Array) -> Result<&T, Status> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        crate::error::internal(format!(
            "Unexpected Arrow array for data type {}",
            array.data_type()
        ))
    })
}

fn checked_string(value: &str) -> Result<Kind, Status> {
    if value.len() > MAX_CELL_BYTES {
        return Err(crate::i18n::status_args(
            tonic::Code::ResourceExhausted,
            "server-template-1c460ef2842f",
            &[("v0", format!("{}", MAX_CELL_BYTES))],
        ));
    }
    Ok(Kind::StringValue(value.to_string()))
}

fn checked_bytes(value: &[u8]) -> Result<Kind, Status> {
    if value.len() > MAX_CELL_BYTES {
        return Err(crate::i18n::status_args(
            tonic::Code::ResourceExhausted,
            "server-template-1c460ef2842f",
            &[("v0", format!("{}", MAX_CELL_BYTES))],
        ));
    }
    Ok(Kind::BytesValue(value.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::{Kind, analytics_status, analytics_value, catalog_table};
    use crate::analytics::catalog::{
        AnalyticsColumnMetadata, AnalyticsLinkMetadata, AnalyticsTableMetadata,
    };
    use crate::analytics::error::AnalyticsError;
    use datafusion::arrow::array::{ArrayRef, Decimal128Array, Int64Array, StringArray};
    use rusty_money::iso;
    use std::collections::HashMap;
    use std::sync::Arc;
    use tonic::Code;

    #[test]
    fn catalog_exposes_a_link_by_alias_only() {
        let table = catalog_table(&AnalyticsTableMetadata {
            id: 1,
            table_name: "invoice".to_string(),
            physical_schema: "billing".to_string(),
            source: None,
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".to_string(),
                display_name: "customer".to_string(),
                field_type: common::field_type::FieldType::Link("address_book".into()),
                rounding: common::money::MoneyRounding::None,
                currency: None,
                option_aliases: HashMap::new(),
            }],
            links: vec![AnalyticsLinkMetadata {
                linked_table: "address_book".to_string(),
                physical_name: "1".to_string(),
                display_name: "customer".to_string(),
            }],
            excluded_money_columns: vec![],
        });

        assert_eq!(
            table
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "customer", "created_at"]
        );
        assert_eq!(table.links[0].source_column, "customer");
        assert!(!table.columns.iter().any(|column| column.name == "1"));
    }

    #[test]
    fn catalog_spells_a_money_columns_currency_as_its_code() {
        let table = catalog_table(&AnalyticsTableMetadata {
            id: 1,
            table_name: "invoice".to_string(),
            physical_schema: "billing".to_string(),
            source: None,
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".to_string(),
                display_name: "total".to_string(),
                field_type: common::field_type::FieldType::Money,
                rounding: common::money::MoneyRounding::None,
                currency: Some(iso::EUR),
                option_aliases: HashMap::new(),
            }],
            links: vec![],
            excluded_money_columns: vec![],
        });

        assert_eq!(
            table
                .columns
                .iter()
                .map(|column| column.currency.as_deref())
                .collect::<Vec<_>>(),
            [None, Some("EUR"), None]
        );
    }

    #[test]
    fn catalog_names_money_columns_it_excludes_without_making_them_columns() {
        let table = catalog_table(&AnalyticsTableMetadata {
            id: 1,
            table_name: "invoice".to_string(),
            physical_schema: "billing".to_string(),
            source: None,
            columns: vec![],
            links: vec![],
            excluded_money_columns: vec!["price".to_string()],
        });

        assert_eq!(table.excluded_money_columns, ["price"]);
        assert!(!table.columns.iter().any(|column| column.name == "price"));
    }

    #[test]
    fn maps_domain_errors_at_the_grpc_boundary() {
        let cases = [
            (
                AnalyticsError::InvalidArgument("invalid".to_string()),
                Code::InvalidArgument,
            ),
            (
                AnalyticsError::PermissionDenied("denied".to_string()),
                Code::PermissionDenied,
            ),
            (
                AnalyticsError::NotFound("missing".to_string()),
                Code::NotFound,
            ),
            (
                AnalyticsError::FailedPrecondition("catalog".to_string()),
                Code::FailedPrecondition,
            ),
            (
                AnalyticsError::Unavailable("stopped".to_string()),
                Code::Unavailable,
            ),
            (
                AnalyticsError::DeadlineExceeded("timeout".to_string()),
                Code::DeadlineExceeded,
            ),
            (
                AnalyticsError::Internal("failure".to_string()),
                Code::Internal,
            ),
            (
                AnalyticsError::Catalog(anyhow::Error::new(sqlx::Error::PoolTimedOut).context("Profile lookup failed")),
                Code::DeadlineExceeded,
            ),
            (
                AnalyticsError::Catalog(anyhow::Error::new(sqlx::Error::PoolClosed).context("Profile lookup failed")),
                Code::Internal,
            ),
        ];

        for (error, expected_code) in cases {
            assert_eq!(analytics_status(error).code(), expected_code);
        }
    }

    #[test]
    fn converts_typed_values_and_nulls() {
        let integers: ArrayRef = Arc::new(Int64Array::from(vec![Some(42), None]));
        let strings: ArrayRef = Arc::new(StringArray::from(vec![Some("invoice"), None]));

        assert_eq!(
            analytics_value(integers.as_ref(), 0, None).unwrap().kind,
            Some(Kind::Int64Value(42))
        );
        assert_eq!(
            analytics_value(strings.as_ref(), 0, None).unwrap().kind,
            Some(Kind::StringValue("invoice".to_string()))
        );
        assert!(matches!(
            analytics_value(integers.as_ref(), 1, None).unwrap().kind,
            Some(Kind::NullValue(_))
        ));
    }

    #[test]
    fn decimals_are_money_in_their_columns_currency() {
        // Postgres NUMERIC arrives as Decimal128(38, 20).
        let scale = 10_i128.pow(20);
        let amounts: ArrayRef = Arc::new(
            Decimal128Array::from(vec![
                105 * scale / 10,
                10_505 * scale / 1000,
                2_000_000_000 * scale,
            ])
            .with_precision_and_scale(38, 20)
            .unwrap(),
        );
        let money = |row| match analytics_value(amounts.as_ref(), row, Some(iso::EUR))
            .unwrap()
            .kind
        {
            Some(Kind::MoneyValue(money)) => (money.amount, money.currency),
            other => panic!("expected money, got {other:?}"),
        };

        assert_eq!(money(0), ("10.50".to_string(), "EUR".to_string()));
        assert_eq!(money(1), ("10.505".to_string(), "EUR".to_string()));
        assert_eq!(money(2), ("2000000000.00".to_string(), "EUR".to_string()));
        assert_eq!(
            analytics_value(amounts.as_ref(), 0, None).unwrap().kind,
            Some(Kind::StringValue("10.5".to_string()))
        );
    }
}
