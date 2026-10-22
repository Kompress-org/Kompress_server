use common::field_type::FieldType;
use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::table_source::{self, TableSource, quote};

use super::model::{CustomerAssignment, RecordIdentity, Validity};
use super::source::{self, PriceSource, SourceColumn, read_date};

#[derive(Clone, Debug)]
pub(super) struct AssignmentSource {
    pub table_id: i64,
    pub table: TableSource,
    pub customer: SourceColumn,
    pub list: SourceColumn,
    pub valid_from: Option<SourceColumn>,
    pub valid_until: Option<SourceColumn>,
}

impl AssignmentSource {
    pub(super) async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        source: &PriceSource,
    ) -> Result<Option<Self>, Status> {
        let row = sqlx::query(
            "SELECT assignment_table_id, assignment_customer_column_id, assignment_list_column_id,
                    assignment_from_column_id, assignment_until_column_id
             FROM pricing_sources WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
        )
        .bind(schema_id)
        .bind(source.id)
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let table_id: Option<i64> = row
            .try_get("assignment_table_id")
            .map_err(crate::error::internal)?;
        let customer_id: Option<i64> = row
            .try_get("assignment_customer_column_id")
            .map_err(crate::error::internal)?;
        let list_id: Option<i64> = row
            .try_get("assignment_list_column_id")
            .map_err(crate::error::internal)?;
        let from_id: Option<i64> = row
            .try_get("assignment_from_column_id")
            .map_err(crate::error::internal)?;
        let until_id: Option<i64> = row
            .try_get("assignment_until_column_id")
            .map_err(crate::error::internal)?;
        let Some(table_id) = table_id else {
            if [customer_id, list_id, from_id, until_id]
                .iter()
                .any(Option::is_some)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-ec295ebbf289",
                ));
            }
            return Ok(None);
        };
        if table_id == source.table_id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-68608b048c13",
            ));
        }
        let table = table_source::load(&mut *connection, table_id).await?;
        if table.schema_id != schema_id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d1bfd9f15167",
            ));
        }
        let columns = source::columns(&mut *connection, table_id).await?;
        let customer = source::column(
            &columns,
            customer_id.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-4260f3ca1f85")
            })?,
        )?;
        let list = source::column(
            &columns,
            list_id.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-8a4706e8b2f7")
            })?,
        )?;
        let customer_target = customer.require_link()?;
        if source
            .customer
            .as_ref()
            .is_some_and(|column| column.target_table != Some(customer_target))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-a4bcbe78da6d",
            ));
        }
        if list.require_link()? != source.list.require_link()? || customer.id == list.id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d155aa757c02",
            ));
        }
        let valid_from = from_id.map(|id| source::column(&columns, id)).transpose()?;
        let valid_until = until_id
            .map(|id| source::column(&columns, id))
            .transpose()?;
        for column in [&valid_from, &valid_until].into_iter().flatten() {
            column.require_type(&[FieldType::Date])?;
        }
        Ok(Some(Self {
            table_id,
            table,
            customer,
            list,
            valid_from,
            valid_until,
        }))
    }

    pub(super) async fn read(
        &self,
        connection: &mut PgConnection,
        schema_id: i64,
        source_id: i64,
    ) -> Result<Vec<CustomerAssignment>, Status> {
        let date = |column: &Option<SourceColumn>| {
            column.as_ref().map_or_else(
                || "NULL::DATE".to_owned(),
                |column| format!("assignment.{}", quote(&column.physical)),
            )
        };
        let query = format!(
            "SELECT assignment.id, assignment.{customer} AS customer_id, assignment.{list} AS list_id,
                    {valid_from} AS valid_from, {valid_until} AS valid_until, list.source_id
             FROM {source} assignment
             LEFT JOIN price_lists list ON list.id = assignment.{list} AND list.schema_id = $1 AND list.deleted = FALSE
             WHERE assignment.deleted = FALSE ORDER BY assignment.id",
            customer = quote(&self.customer.physical), list = quote(&self.list.physical),
            valid_from = date(&self.valid_from), valid_until = date(&self.valid_until), source = self.table.read_sql(),
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(schema_id)
            .fetch_all(&mut *connection)
            .await
            .map_err(crate::error::internal)?;
        let mut assignments = Vec::with_capacity(rows.len());
        let mut ids = std::collections::HashSet::new();
        for row in rows {
            if row
                .try_get::<Option<i64>, _>("source_id")
                .map_err(crate::error::internal)?
                != Some(source_id)
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-59c3adee3b6b",
                ));
            }
            let customer = RecordIdentity::new(
                self.customer.require_link()?,
                row.try_get("customer_id").map_err(crate::error::internal)?,
            )?;
            let assignment = CustomerAssignment {
                id: row.try_get("id").map_err(crate::error::internal)?,
                customer: super::identity::canonical(&mut *connection, customer).await?,
                list_id: row.try_get("list_id").map_err(crate::error::internal)?,
                validity: Validity {
                    from: read_date(&row, "valid_from")?,
                    until: read_date(&row, "valid_until")?,
                },
            };
            assignment.validity.validate()?;
            if assignment.id <= 0 || assignment.list_id <= 0 || !ids.insert(assignment.id) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-3aa805ccb1e6",
                ));
            }
            assignments.push(assignment);
        }
        validate(&assignments)?;
        Ok(assignments)
    }
}

pub(super) fn validate(assignments: &[CustomerAssignment]) -> Result<(), Status> {
    let mut sorted: Vec<_> = assignments.iter().collect();
    sorted.sort_by_key(|assignment| {
        (
            assignment.customer.table_id,
            assignment.customer.row_id,
            assignment.validity.from,
            assignment.id,
        )
    });
    for assignment in &sorted {
        assignment.validity.validate()?;
    }
    for pair in sorted.windows(2) {
        if pair[0].customer == pair[1].customer && pair[0].validity.overlaps(pair[1].validity) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-6c380557127d",
                &[
                    ("v0", format!("{}", pair[0].id)),
                    ("v1", format!("{}", pair[1].id)),
                ],
            ));
        }
    }
    Ok(())
}
