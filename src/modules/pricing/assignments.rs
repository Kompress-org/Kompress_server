use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::catalog::shared::table_source::{self, TableSource};
use crate::catalog::shared::typed_column::{DateColumn, LinkColumn};

use super::model::{CustomerAssignment, RecordIdentity, Validity};
use super::source::{self, PriceSource, read_date, read_required};

#[derive(Clone, Debug)]
pub(super) struct AssignmentSource {
    pub table_id: i64,
    pub table: TableSource,
    pub customer: LinkColumn,
    list: LinkColumn,
    valid_from: Option<DateColumn>,
    valid_until: Option<DateColumn>,
}

impl AssignmentSource {
    pub(super) async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        source: &PriceSource,
    ) -> Result<Option<Self>, Status> {
        let row = sqlx::query!(
            "SELECT assignment_table_id, assignment_customer_column_id, assignment_list_column_id,
                    assignment_from_column_id, assignment_until_column_id
             FROM sources WHERE schema_id = $1 AND id = $2 AND deleted = FALSE",
            schema_id,
            source.id,
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        let table_id: Option<i64> = row.assignment_table_id;
        let customer_id: Option<i64> = row.assignment_customer_column_id;
        let list_id: Option<i64> = row.assignment_list_column_id;
        let from_id: Option<i64> = row.assignment_from_column_id;
        let until_id: Option<i64> = row.assignment_until_column_id;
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
        let customer_meta = source::column(
            &columns,
            customer_id.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-4260f3ca1f85")
            })?,
        )?;
        let list_meta = source::column(
            &columns,
            list_id.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-8a4706e8b2f7")
            })?,
        )?;
        let customer = source::link(customer_meta, table_id)?;
        let customer_target = customer.target_table_id();
        if source
            .customer
            .as_ref()
            .is_some_and(|column| column.target_table_id() != customer_target)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-a4bcbe78da6d",
            ));
        }
        let list = source::link(list_meta, table_id)?;
        if list.target_table_id() != source.list.target_table_id() || customer_meta.id == list_meta.id {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d155aa757c02",
            ));
        }
        let from_meta = from_id.map(|id| source::column(&columns, id)).transpose()?;
        let until_meta = until_id.map(|id| source::column(&columns, id)).transpose()?;
        let valid_from = from_meta.map(|column| source::date(column, table_id)).transpose()?;
        let valid_until = until_meta.map(|column| source::date(column, table_id)).transpose()?;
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
        let date = |column: &Option<DateColumn>| {
            column.as_ref().map_or_else(
                || "NULL::DATE".to_owned(),
                |column| column.qualified("assignment"),
            )
        };
        let query = format!(
            "SELECT assignment.id, {customer} AS customer_id, {list} AS list_id,
                    {valid_from} AS valid_from, {valid_until} AS valid_until, list.source_id
             FROM {source} assignment
             LEFT JOIN price_lists list ON list.id = {list} AND list.schema_id = $1 AND list.deleted = FALSE
             WHERE assignment.deleted = FALSE ORDER BY assignment.id",
            customer = self.customer.qualified("assignment"), list = self.list.qualified("assignment"),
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
                self.customer.target_table_id(),
                read_required(&self.customer, &row, "customer_id")?,
            )?;
            let assignment = CustomerAssignment {
                id: row.try_get("id").map_err(crate::error::internal)?,
                customer: super::identity::canonical(&mut *connection, customer).await?,
                list_id: read_required(&self.list, &row, "list_id")?,
                validity: Validity {
                    from: read_date(self.valid_from.as_ref(), &row, "valid_from")?,
                    until: read_date(self.valid_until.as_ref(), &row, "valid_until")?,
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
