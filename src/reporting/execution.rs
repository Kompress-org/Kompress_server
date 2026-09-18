use super::{
    ReportingServiceImpl,
    authorization::Actor,
    parameters::{self, Parameter, Scalar},
    store,
};
use crate::analytics::{PreparedAnalyticsQuery, grpc::analytics_status};
use crate::auth::rbac;
use common::proto::komp_ac::analytics::*;
use common::reporting::{self, enum_value};
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::sql::parser::{DFParser, Statement};
use datafusion::sql::sqlparser::ast::{Expr, Value, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

fn validate_sql(dataset: &ReportDatasetDefinition) -> Result<(), Status> {
    crate::analytics::engine::validate_read_only_query(&dataset.sql).map_err(analytics_status)?;
    struct Parameters(HashSet<String>);
    impl Visitor for Parameters {
        type Break = ();
        fn pre_visit_expr(&mut self, expression: &Expr) -> ControlFlow<Self::Break> {
            if let Expr::Value(value) = expression {
                if let Value::Placeholder(name) = &value.value {
                    self.0.insert(name.clone());
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut found = Parameters(HashSet::new());
    let statements = DFParser::parse_sql_with_dialect(&dataset.sql, &PostgreSqlDialect {})
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    for statement in statements {
        if let Statement::Statement(statement) = statement {
            let _ = statement.visit(&mut found);
        }
    }
    let declared: HashSet<_> = dataset
        .parameters
        .iter()
        .map(|parameter| format!("${}", parameter.key))
        .collect();
    if found.0 != declared {
        return Err(Status::invalid_argument(
            "SQL placeholders must match the dataset's named parameters exactly",
        ));
    }
    Ok(())
}

fn check_schema(
    schema: &datafusion::arrow::datatypes::Schema,
    dataset: &ReportDatasetDefinition,
) -> Result<(), Status> {
    if schema.fields().len() != dataset.columns.len() {
        return Err(Status::failed_precondition(
            "Query result columns no longer match the saved dataset. Review its definition.",
        ));
    }
    let mut names = HashSet::new();
    for field in schema.fields() {
        if !names.insert(field.name()) {
            return Err(Status::failed_precondition(
                "Query columns need unique aliases",
            ));
        }
        let column = dataset
            .columns
            .iter()
            .find(|column| &column.key == field.name())
            .ok_or_else(|| {
                Status::failed_precondition(format!("Unexpected query column '{}'", field.name()))
            })?;
        let kind: ReportDataType =
            enum_value(column.data_type, "column type").map_err(Status::failed_precondition)?;
        let valid = match kind {
            ReportDataType::Text => matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ),
            ReportDataType::Integer => field.data_type().is_integer(),
            ReportDataType::Decimal => {
                field.data_type().is_integer()
                    || matches!(
                        field.data_type(),
                        DataType::Decimal128(_, _) | DataType::Decimal256(_, _)
                    )
            }
            ReportDataType::Date => {
                matches!(field.data_type(), DataType::Date32 | DataType::Date64)
            }
            ReportDataType::Timestamp => matches!(field.data_type(), DataType::Timestamp(_, _)),
            ReportDataType::Boolean => matches!(field.data_type(), DataType::Boolean),
            ReportDataType::Unspecified => false,
        };
        if !valid {
            return Err(Status::failed_precondition(format!(
                "Query column '{}' has a different type than its dataset definition",
                column.key
            )));
        }
    }
    Ok(())
}

fn dashboard_parameters(dashboard: &ReportDashboardDefinition) -> Vec<ReportParameter> {
    dashboard
        .filters
        .iter()
        .filter_map(|filter| filter.parameter.clone())
        .collect()
}

fn bind_dataset(
    dataset_id: &str,
    dataset: &ReportDatasetDefinition,
    dashboard: &ReportDashboardDefinition,
    values: &HashMap<String, Parameter>,
    actor: &Actor,
) -> Result<HashMap<String, Parameter>, Status> {
    let mut bound = parameters::resolve(&dataset.parameters, &[], actor.today, true)?;
    for filter in &dashboard.filters {
        let parameter = filter
            .parameter
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("Missing dashboard parameter"))?;
        let value = values
            .get(&parameter.key)
            .ok_or_else(|| Status::invalid_argument("Missing filter value"))?;
        if filter.targets.iter().any(|target| target.dataset_id == dataset_id) {
            parameters::validate_value(parameter, value, false)?;
        }
        for target in filter
            .targets
            .iter()
            .filter(|target| target.dataset_id == dataset_id)
        {
            let declaration = dataset
                .parameters
                .iter()
                .find(|parameter| parameter.key == target.parameter_key)
                .ok_or_else(|| Status::failed_precondition("Unknown dataset parameter"))?;
            parameters::validate_value(declaration, value, false)?;
            bound.insert(target.parameter_key.clone(), value.clone());
        }
    }
    for declaration in &dataset.parameters {
        let value = bound
            .get(&declaration.key)
            .ok_or_else(|| Status::invalid_argument("Missing dataset parameter"))?;
        parameters::validate_value(declaration, value, false)?;
    }
    Ok(bound)
}

fn inline_report(
    definition: &ReportDefinition,
    purpose: ReportExecutionPurpose,
) -> Result<(ReportDefinition, Vec<ReportDatasetSnapshot>), Status> {
    if !matches!(purpose, ReportExecutionPurpose::Preview | ReportExecutionPurpose::Export) {
        return Err(Status::invalid_argument("Unsaved reports support preview and export only"));
    }
    reporting::validate_draft(definition).map_err(Status::invalid_argument)?;
    let snapshots = match &definition.content {
        Some(report_definition::Content::Dashboard(dashboard)) => {
            if !dashboard.dataset_versions.is_empty() {
                return Err(Status::invalid_argument("Include dataset definitions in the temporary report"));
            }
            let mut keys = HashSet::new();
            if dashboard.queries.iter().any(|query| query.key.is_empty() || !keys.insert(query.key.as_str())) {
                return Err(Status::invalid_argument("Temporary report queries need unique nonempty keys"));
            }
            dashboard.queries.iter().map(|query| ReportDatasetSnapshot {
                dataset_id: query.key.clone(), version: 0, definition: query.definition.clone(),
            }).collect()
        }
        _ => Vec::new(),
    };
    Ok((definition.clone(), snapshots))
}

impl ReportingServiceImpl {
    async fn prepare_dataset(
        &self,
        actor: &Actor,
        profile: &str,
        dataset: &ReportDatasetDefinition,
        values: HashMap<String, Parameter>,
        export: bool,
        infer_columns: bool,
    ) -> Result<PreparedAnalyticsQuery, Status> {
        validate_sql(dataset)?;
        let readable = self
            .analytics
            .readable_catalog(&actor.role, profile)
            .await?;
        let tables = if export {
            let mut tables = vec![];
            for table in readable {
                match rbac::authorize_table_for_role(
                    &self.pool,
                    &actor.role,
                    profile,
                    &table.table_name,
                    rbac::action::EXPORT,
                )
                .await
                {
                    Ok(()) => tables.push(table),
                    Err(error) if error.code() == tonic::Code::PermissionDenied => (),
                    Err(error) => return Err(error),
                }
            }
            tables
        } else {
            readable
        };
        let prepared = self
            .analytics
            .runtime
            .execute_with_parameters(
                profile,
                &tables,
                &dataset.sql,
                dataset.max_rows,
                parameters::sql_values(values)?,
            )
            .await
            .map_err(analytics_status)?;
        if !infer_columns { check_schema(prepared.schema().as_ref(), dataset)?; }
        Ok(prepared)
    }

    async fn describe_dataset(
        &self,
        actor: &Actor,
        profile: &str,
        dataset: &ReportDatasetDefinition,
    ) -> Result<(), Status> {
        let result = async {
            validate_sql(dataset)?;
            let values = parameters::resolve(&dataset.parameters, &[], actor.today, true)?;
            let tables = self.analytics.readable_catalog(&actor.role, profile).await?;
            let schema = self.analytics.runtime.describe_with_parameters(
                profile, &tables, &dataset.sql, parameters::sql_values(values)?,
            ).await.map_err(analytics_status)?;
            check_schema(schema.as_ref(), dataset)
        }.await;
        result.map_err(|error: Status| Status::new(error.code(), format!("SQL · {}: {}", dataset.title, error.message())))
    }

    pub(super) async fn require_source_access(
        &self,
        actor: &Actor,
        profile: &str,
        definition: &ReportDefinition,
        snapshots: &[ReportDatasetSnapshot],
    ) -> Result<(), Status> {
        match definition.content.as_ref() {
            Some(report_definition::Content::Dataset(dataset)) => {
                self.describe_dataset(actor, profile, dataset).await
            }
            Some(report_definition::Content::Dashboard(dashboard)) => {
                // Planning uses only the caller's readable catalog and never scans rows.
                reporting::validate_dashboard_datasets(dashboard, snapshots).map_err(Status::failed_precondition)?;
                for snapshot in snapshots {
                    let dataset = snapshot.definition.as_ref()
                        .ok_or_else(|| Status::failed_precondition("A report query is missing"))?;
                    self.describe_dataset(actor, profile, dataset).await.map_err(|error| {
                        match error.code() {
                            tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition | tonic::Code::PermissionDenied =>
                                Status::permission_denied("This report requires source data that is not available to your account"),
                            _ => error,
                        }
                    })?;
                }
                Ok(())
            }
            None => Err(Status::failed_precondition("Missing report definition")),
        }
    }

    pub(super) async fn validate_publication(
        &self,
        actor: &Actor,
        profile: &str,
        definition: &ReportDefinition,
        snapshots: &[ReportDatasetSnapshot],
    ) -> Result<(), Status> {
        match definition
            .content
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("A definition is required"))?
        {
            report_definition::Content::Dataset(dataset) => {
                self.describe_dataset(actor, profile, dataset).await?;
            }
            report_definition::Content::Dashboard(dashboard) => {
                for snapshot in snapshots {
                    let dataset = snapshot.definition.as_ref().ok_or_else(|| {
                        Status::failed_precondition("A dataset snapshot is missing")
                    })?;
                    self.describe_dataset(actor, profile, dataset).await.map_err(|error| {
                        Status::new(error.code(), format!("Query '{}': {}", snapshot.dataset_id, error.message()))
                    })?;
                }
                for panel in &dashboard.panels {
                    for action in &panel.actions {
                        match &action.target {
                            Some(report_panel_action::Target::Record(action)) => {
                                if rbac::resolve_table_object(
                                    &self.pool,
                                    profile,
                                    &action.table_name,
                                )
                                .await?
                                .is_none()
                                {
                                    return Err(Status::invalid_argument(
                                        "Record action refers to an unknown table",
                                    ));
                                }
                            }
                            Some(report_panel_action::Target::Dashboard(action)) => {
                                let target = store::load(
                                    &self.pool,
                                    &ReportAssetRef {
                                        profile_name: profile.into(),
                                        asset_id: action.dashboard_id.clone(),
                                    },
                                )
                                .await?;
                                let target = self.published_report(actor, profile, &target).await?;
                                let Some(report_definition::Content::Dashboard(target)) =
                                    target.definition.0.content
                                else {
                                    return Err(Status::invalid_argument(
                                        "Dashboard action refers to a dataset",
                                    ));
                                };
                                let source = snapshots
                                    .iter()
                                    .find(|snapshot| snapshot.dataset_id == panel.dataset_id)
                                    .and_then(|snapshot| snapshot.definition.as_ref())
                                    .ok_or_else(|| {
                                        Status::invalid_argument("Action dataset is missing")
                                    })?;
                                for binding in &action.bindings {
                                    let field = source
                                        .columns
                                        .iter()
                                        .find(|column| column.key == binding.column_key)
                                        .ok_or_else(|| {
                                            Status::invalid_argument("Action field is missing")
                                        })?;
                                    if !target
                                        .filters
                                        .iter()
                                        .filter_map(|filter| filter.parameter.as_ref())
                                        .any(|parameter| {
                                            parameter.key == binding.filter_key
                                                && parameter.data_type == field.data_type
                                        })
                                    {
                                        return Err(Status::invalid_argument(
                                            "Dashboard action filter does not match its source field",
                                        ));
                                    }
                                }
                            }
                            _ => (),
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn validate_lookups(
        &self,
        actor: &Actor,
        profile: &str,
        dashboard: &ReportDashboardDefinition,
        snapshots: &[ReportDatasetSnapshot],
        values: &HashMap<String, Parameter>,
        dataset_id: &str,
    ) -> Result<(), Status> {
        for filter in &dashboard.filters {
            if !filter.targets.iter().any(|target| target.dataset_id == dataset_id) {
                continue;
            }
            let Some(parameter) = &filter.parameter else {
                continue;
            };
            let Some(lookup) = &parameter.lookup else {
                continue;
            };
            let selected = values
                .get(&parameter.key)
                .ok_or_else(|| Status::invalid_argument("Missing selection value"))?;
            if selected
                .values
                .iter()
                .all(|value| matches!(value, Scalar::Null))
            {
                continue;
            }
            let dataset = snapshots
                .iter()
                .find(|snapshot| snapshot.dataset_id == lookup.dataset_id)
                .and_then(|snapshot| snapshot.definition.as_ref())
                .ok_or_else(|| Status::failed_precondition("Lookup dataset is missing"))?;
            let bound = bind_dataset(&lookup.dataset_id, dataset, dashboard, values, actor)?;
            let mut query = self
                .prepare_dataset(actor, profile, dataset, bound, false, false)
                .await?;
            let index = query
                .schema()
                .index_of(&lookup.value_field)
                .map_err(|error| Status::failed_precondition(error.to_string()))?;
            let mut choices = Vec::new();
            while let Some(batch) = query.next_batch().await.map_err(analytics_status)? {
                let array = batch.column(index);
                for row in 0..batch.num_rows() {
                    if array.is_null(row) {
                        continue;
                    }
                    let text = array_value_to_string(array, row)
                        .map_err(|error| crate::error::internal(error.to_string()))?;
                    let value = match selected.kind {
                        ReportDataType::Text => report_scalar::Value::Text(text),
                        ReportDataType::Integer => report_scalar::Value::Integer(text),
                        ReportDataType::Decimal => report_scalar::Value::Decimal(text),
                        ReportDataType::Date => report_scalar::Value::Date(text),
                        ReportDataType::Timestamp => report_scalar::Value::Timestamp(text),
                        ReportDataType::Boolean => {
                            report_scalar::Value::Boolean(text.parse().map_err(|_| {
                                Status::failed_precondition("Invalid boolean lookup value")
                            })?)
                        }
                        ReportDataType::Unspecified => {
                            return Err(Status::failed_precondition("Unknown lookup type"));
                        }
                    };
                    choices.push(parameters::parse_scalar(
                        &ReportScalar { value: Some(value) },
                        selected.kind,
                    )?);
                }
            }
            if query.truncated() {
                return Err(Status::failed_precondition(
                    "Lookup choices exceeded the dataset row limit; narrow the choice query",
                ));
            }
            if selected
                .values
                .iter()
                .any(|value| !matches!(value, Scalar::Null) && !choices.contains(value))
            {
                return Err(Status::invalid_argument(format!(
                    "Selection for '{}' is no longer available",
                    parameter.label
                )));
            }
        }
        Ok(())
    }

    pub(super) async fn execute_dataset(
        &self,
        actor: &Actor,
        request: ExecuteReportDatasetRequest,
    ) -> Result<ReceiverStream<Result<AnalyticsResultBatch, Status>>, Status> {
        let reference = request
            .asset
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("An asset reference is required"))?;
        let purpose: ReportExecutionPurpose =
            enum_value(request.purpose, "execution purpose").map_err(Status::invalid_argument)?;
        let inline = request.definition.is_some();
        let (definition, snapshots) = if let Some(definition) = &request.definition {
            inline_report(definition, purpose)?
        } else {
            let asset = store::load(&self.pool, reference).await?;
            let result = if purpose == ReportExecutionPurpose::Preview {
                actor.require_edit(&asset)?;
                store::check_revision(&asset, request.version)?;
                (asset.draft.0.clone(), self.snapshots(&reference.profile_name, &asset.draft, true).await?)
            } else {
                let version = self.published_report(actor, &reference.profile_name, &asset).await?;
                if request.version != asset.published_version as u64 {
                    return Err(Status::failed_precondition("The published report changed. Refresh it before requesting data."));
                }
                (version.definition.0, version.datasets.0)
            };
            reporting::validate_definition(&result.0).map_err(Status::failed_precondition)?;
            result
        };
        let (dataset, values) = match definition
            .content
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("Missing report definition"))?
        {
            report_definition::Content::Dataset(dataset) => {
                if !request.dataset_id.is_empty() && request.dataset_id != reference.asset_id {
                    return Err(Status::invalid_argument(
                        "Dataset reference does not match the requested asset",
                    ));
                }
                (
                    dataset,
                    parameters::resolve(&dataset.parameters, &request.filters, actor.today, false)?,
                )
            }
            report_definition::Content::Dashboard(dashboard) => {
                reporting::validate_dashboard_datasets(dashboard, &snapshots)
                    .map_err(Status::failed_precondition)?;
                let dataset = snapshots
                    .iter()
                    .find(|snapshot| snapshot.dataset_id == request.dataset_id)
                    .and_then(|snapshot| snapshot.definition.as_ref())
                    .ok_or_else(|| {
                        Status::permission_denied("This dataset is not part of the report")
                    })?;
                let parameters = dashboard_parameters(dashboard);
                let values =
                    parameters::resolve(&parameters, &request.filters, actor.today, true)?;
                parameters::validate_period(dashboard, &values, dashboard.panels.iter().any(|panel| panel.dataset_id == request.dataset_id))?;
                self.validate_lookups(
                    actor,
                    &reference.profile_name,
                    dashboard,
                    &snapshots,
                    &values,
                    &request.dataset_id,
                )
                .await?;
                (
                    dataset,
                    bind_dataset(&request.dataset_id, dataset, dashboard, &values, actor)?,
                )
            }
        };
        let query = self
            .prepare_dataset(
                actor,
                &reference.profile_name,
                dataset,
                values,
                purpose == ReportExecutionPurpose::Export,
                inline && dataset.columns.is_empty(),
            )
            .await?;
        let (sender, receiver) = mpsc::channel(2);
        tokio::spawn(crate::analytics::grpc::stream_query(query, sender));
        Ok(ReceiverStream::new(receiver))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_parameters_are_parsed_as_syntax_and_must_all_be_used() {
        let mut dataset = ReportDatasetDefinition {
            sql: "SELECT CAST($amount AS DECIMAL(20, 2)) AS amount, '$fake' AS label".into(),
            parameters: vec![ReportParameter {
                key: "amount".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(validate_sql(&dataset).is_ok());
        dataset.sql = "SELECT $unknown AS amount".into();
        assert!(validate_sql(&dataset).is_err());
        dataset.sql = "SELECT 1; DELETE FROM invoices".into();
        assert!(validate_sql(&dataset).is_err());
        dataset.sql = "SELECT 1 /* $amount */".into();
        assert!(validate_sql(&dataset).is_err());
    }

    #[test]
    fn temporary_reports_use_inline_queries_and_explicit_execution_purposes() {
        let mut definition = ReportDefinition { schema_version: 1, content: Some(report_definition::Content::Dashboard(
            ReportDashboardDefinition { title: "Temporary".into(), queries: vec![ReportQuery { key: "totals".into(),
                definition: Some(ReportDatasetDefinition { title: "Totals".into(), sql: "SELECT 1 AS total".into(), ..Default::default() }) }],
                ..Default::default() }
        )) };
        for purpose in [ReportExecutionPurpose::Preview, ReportExecutionPurpose::Export] {
            let (copy, snapshots) = inline_report(&definition, purpose).unwrap();
            assert_eq!(copy, definition);
            assert_eq!(snapshots[0].dataset_id, "totals");
            assert_eq!(snapshots[0].version, 0);
        }
        for purpose in [ReportExecutionPurpose::View, ReportExecutionPurpose::Drill, ReportExecutionPurpose::Unspecified] {
            assert_eq!(inline_report(&definition, purpose).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        let Some(report_definition::Content::Dashboard(dashboard)) = &mut definition.content else { unreachable!() };
        dashboard.dataset_versions.push(ReportDatasetVersionRef { dataset_id: "private".into(), version: 1 });
        assert!(inline_report(&definition, ReportExecutionPurpose::Preview).is_err());
    }

}
