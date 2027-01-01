use common::field_type::FieldType;
use super::{
    ReportingServiceImpl,
    authorization::Actor,
    parameters::{self, Parameter, Scalar},
    store,
};
use crate::analytics::{PreparedAnalyticsQuery, grpc::analytics_status};
use crate::auth::rbac;
use common::proto::kompress::analytics::{execute_report_dataset_request::Source, *};
use common::reporting::{self, enum_value};
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::sql::sqlparser::ast::{Expr, Query, Value, Visit, Visitor};
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;

/// Checks the dataset query and returns its parsed tree for the other report
/// checks to inspect.
fn validate_sql(dataset: &ReportDatasetDefinition) -> Result<Box<Query>, Status> {
    let query = crate::analytics::engine::validate_read_only_query(&dataset.sql)
        .map_err(analytics_status)?;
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
    let _ = query.visit(&mut found);
    let declared: HashSet<_> = dataset
        .parameters
        .iter()
        .map(|parameter| format!("${}", parameter.key))
        .collect();
    if found.0 != declared {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-f1dda6b871b3",
        ));
    }
    Ok(query)
}

fn view_date_filter(
    dataset: &ReportDatasetDefinition,
    period: Option<&ReportViewPeriod>,
) -> Result<Option<crate::analytics::engine::ViewDateFilter>, Status> {
    let Some(period) = period else {
        return Ok(None);
    };
    let source = dataset
        .view_date
        .as_ref()
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-0dabbc5e33ac"))?;
    let parse = |value: &str| -> Result<jiff::civil::Date, Status> {
        let date: jiff::civil::Date = value.parse().map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-2f5001db28fe")
        })?;
        if value.len() != 10 || date.to_string() != value {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-2f5001db28fe",
            ));
        }
        Ok(date)
    };
    let start = parse(&period.start)?;
    let end = parse(&period.end)?;
    if start > end {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-23e9b0dc5bd2",
        ));
    }
    let epoch = jiff::civil::date(1970, 1, 1);
    let days = |date: jiff::civil::Date| {
        date.since((jiff::Unit::Day, epoch))
            .map(|span| span.get_days())
            .map_err(|error| Status::invalid_argument(error.to_string()))
    };
    Ok(Some(crate::analytics::engine::ViewDateFilter {
        table: source.table_name.clone(),
        column: source.column_name.clone(),
        start: days(start)?,
        end: days(end)?,
    }))
}

fn validate_view_date(
    dataset: &ReportDatasetDefinition,
    query: &Query,
    tables: &[crate::analytics::catalog::AnalyticsTableMetadata],
) -> Result<(), Status> {
    let Some(source) = &dataset.view_date else {
        return Ok(());
    };
    let column = tables
        .iter()
        .find(|table| table.table_name == source.table_name)
        .and_then(|table| {
            table
                .columns
                .iter()
                .find(|column| column.display_name == source.column_name)
        })
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-34b08a15108a")
        })?;
    if column.field_type != FieldType::Date {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-73ccd58fcdd7",
        ));
    }
    struct References<'a> {
        table: &'a str,
        found: bool,
        shadowed: bool,
    }
    impl Visitor for References<'_> {
        type Break = ();
        fn pre_visit_relation(
            &mut self,
            relation: &datafusion::sql::sqlparser::ast::ObjectName,
        ) -> ControlFlow<()> {
            if relation
                .0
                .last()
                .and_then(|part| part.as_ident())
                .is_some_and(|name| {
                    if name.quote_style.is_some() {
                        name.value == self.table
                    } else {
                        name.value.to_lowercase() == self.table
                    }
                })
            {
                self.found = true;
            }
            ControlFlow::Continue(())
        }
        fn pre_visit_query(
            &mut self,
            query: &datafusion::sql::sqlparser::ast::Query,
        ) -> ControlFlow<()> {
            if query.with.as_ref().is_some_and(|with| {
                with.cte_tables.iter().any(|cte| {
                    let name = &cte.alias.name;
                    if name.quote_style.is_some() {
                        name.value == self.table
                    } else {
                        name.value.to_lowercase() == self.table
                    }
                })
            }) {
                self.shadowed = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut references = References {
        table: &source.table_name,
        found: false,
        shadowed: false,
    };
    let _ = query.visit(&mut references);
    if !references.found || references.shadowed {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-739a706cdc22",
        ));
    }
    Ok(())
}

fn check_schema(
    schema: &datafusion::arrow::datatypes::Schema,
    dataset: &ReportDatasetDefinition,
) -> Result<(), Status> {
    if schema.fields().len() != dataset.columns.len() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-ca3cfe7a6d9c",
        ));
    }
    let mut names = HashSet::new();
    for field in schema.fields() {
        if !names.insert(field.name()) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-c1b8383540dd",
            ));
        }
        let column = dataset
            .columns
            .iter()
            .find(|column| &column.key == field.name())
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::FailedPrecondition,
                    "server-template-ff70b776b7cd",
                    &[("v0", format!("{}", field.name()))],
                )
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
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-06fd2844bbea",
                &[("v0", format!("{}", column.key))],
            ));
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
        let parameter = filter.parameter.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-f09ac7af0104")
        })?;
        let value = values.get(&parameter.key).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-18a80064e159")
        })?;
        if filter
            .targets
            .iter()
            .any(|target| target.dataset_id == dataset_id)
        {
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
                .ok_or_else(|| {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-9ac16a6874d0")
                })?;
            parameters::validate_value(declaration, value, false)?;
            bound.insert(target.parameter_key.clone(), value.clone());
        }
    }
    for declaration in &dataset.parameters {
        let value = bound.get(&declaration.key).ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-e6bc02ec8b96")
        })?;
        parameters::validate_value(declaration, value, false)?;
    }
    Ok(bound)
}

/// What is executed and what for have to fit. A number of a draft never counts
/// as the number of a published version.
fn check_source(source: &Source, purpose: ReportExecutionPurpose) -> Result<(), Status> {
    use ReportExecutionPurpose::{Drill, Export, Preview, View};
    let allowed = match source {
        Source::DraftRevision(_) => matches!(purpose, Preview),
        Source::PublishedVersion(_) => matches!(purpose, View | Export | Drill),
        Source::InlineDefinition(_) => matches!(purpose, Preview | Export),
    };
    if !allowed {
        return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-report-source-purpose"));
    }
    Ok(())
}

fn inline_report(definition: &ReportDefinition) -> Result<(ReportDefinition, Vec<ReportDatasetSnapshot>), Status> {
    reporting::validate_draft(definition).map_err(Status::invalid_argument)?;
    let snapshots = match &definition.content {
        Some(report_definition::Content::Dashboard(dashboard)) => {
            if !dashboard.dataset_versions.is_empty() {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-01ef27431841",
                ));
            }
            let mut keys = HashSet::new();
            if dashboard
                .queries
                .iter()
                .any(|query| query.key.is_empty() || !keys.insert(query.key.as_str()))
            {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-b21383104466",
                ));
            }
            dashboard
                .queries
                .iter()
                .map(|query| ReportDatasetSnapshot {
                    dataset_id: query.key.clone(),
                    version: 0,
                    definition: query.definition.clone(),
                })
                .collect()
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
        view_period: Option<&ReportViewPeriod>,
    ) -> Result<PreparedAnalyticsQuery, Status> {
        let query = validate_sql(dataset)?;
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
        validate_view_date(dataset, &query, &tables)?;
        let date_filter = view_date_filter(dataset, view_period)?;
        let prepared = self
            .analytics
            .runtime
            .execute_with_date_filter(
                profile,
                &tables,
                &dataset.sql,
                dataset.max_rows,
                parameters::sql_values(values)?,
                date_filter.as_ref(),
            )
            .await
            .map_err(analytics_status)?;
        if !infer_columns {
            check_schema(prepared.schema().as_ref(), dataset)?;
        }
        Ok(prepared)
    }

    async fn describe_dataset(
        &self,
        actor: &Actor,
        profile: &str,
        dataset: &ReportDatasetDefinition,
    ) -> Result<(), Status> {
        let result = async {
            let query = validate_sql(dataset)?;
            let values = parameters::resolve(&dataset.parameters, &[], actor.today, true)?;
            let tables = self
                .analytics
                .readable_catalog(&actor.role, profile)
                .await?;
            validate_view_date(dataset, &query, &tables)?;
            let schema = self
                .analytics
                .runtime
                .describe_with_parameters(
                    profile,
                    &tables,
                    &dataset.sql,
                    parameters::sql_values(values)?,
                )
                .await
                .map_err(analytics_status)?;
            check_schema(schema.as_ref(), dataset)
        }
        .await;
        result.map_err(|error: Status| {
            crate::i18n::status_args(
                error.code(),
                "server-template-a980e814b53d",
                &[
                    ("v0", format!("{}", dataset.title)),
                    ("detail1", error.message().to_owned()),
                ],
            )
        })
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
                reporting::validate_dashboard_datasets(dashboard, snapshots)
                    .map_err(Status::failed_precondition)?;
                for snapshot in snapshots {
                    let dataset = snapshot.definition.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::FailedPrecondition, "server-074597cacb2d")
                    })?;
                    self.describe_dataset(actor, profile, dataset)
                        .await
                        .map_err(|error| match error.code() {
                            tonic::Code::InvalidArgument
                            | tonic::Code::FailedPrecondition
                            | tonic::Code::PermissionDenied => crate::i18n::status(
                                tonic::Code::PermissionDenied,
                                "server-5577f625eeab",
                            ),
                            _ => error,
                        })?;
                }
                Ok(())
            }
            None => Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-509d45729b6c",
            )),
        }
    }

    pub(super) async fn validate_publication(
        &self,
        actor: &Actor,
        profile: &str,
        definition: &ReportDefinition,
        snapshots: &[ReportDatasetSnapshot],
    ) -> Result<(), Status> {
        match definition.content.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-2ae644f095a6")
        })? {
            report_definition::Content::Dataset(dataset) => {
                self.describe_dataset(actor, profile, dataset).await?;
            }
            report_definition::Content::Dashboard(dashboard) => {
                for snapshot in snapshots {
                    let dataset = snapshot.definition.as_ref().ok_or_else(|| {
                        crate::i18n::status(tonic::Code::FailedPrecondition, "server-a1d0d6458915")
                    })?;
                    self.describe_dataset(actor, profile, dataset)
                        .await
                        .map_err(|error| {
                            crate::i18n::status_args(
                                error.code(),
                                "server-template-eb332186ec48",
                                &[
                                    ("v0", format!("{}", snapshot.dataset_id)),
                                    ("detail1", error.message().to_owned()),
                                ],
                            )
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
                                    return Err(crate::i18n::status(
                                        tonic::Code::InvalidArgument,
                                        "server-af2eee551c9b",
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
                                    return Err(crate::i18n::status(
                                        tonic::Code::InvalidArgument,
                                        "server-a22d8a8829c9",
                                    ));
                                };
                                let source = snapshots
                                    .iter()
                                    .find(|snapshot| snapshot.dataset_id == panel.dataset_id)
                                    .and_then(|snapshot| snapshot.definition.as_ref())
                                    .ok_or_else(|| {
                                        crate::i18n::status(
                                            tonic::Code::InvalidArgument,
                                            "server-9f7f2da52f17",
                                        )
                                    })?;
                                for binding in &action.bindings {
                                    let field = source
                                        .columns
                                        .iter()
                                        .find(|column| column.key == binding.column_key)
                                        .ok_or_else(|| {
                                            crate::i18n::status(
                                                tonic::Code::InvalidArgument,
                                                "server-445c24ac6201",
                                            )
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
                                        return Err(crate::i18n::status(
                                            tonic::Code::InvalidArgument,
                                            "server-67fcbfa0b300",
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
            if !filter
                .targets
                .iter()
                .any(|target| target.dataset_id == dataset_id)
            {
                continue;
            }
            let Some(parameter) = &filter.parameter else {
                continue;
            };
            let Some(lookup) = &parameter.lookup else {
                continue;
            };
            let selected = values.get(&parameter.key).ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-771bef06f373")
            })?;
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
                .ok_or_else(|| {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-29023ba4bf7e")
                })?;
            let bound = bind_dataset(&lookup.dataset_id, dataset, dashboard, values, actor)?;
            let mut query = self
                .prepare_dataset(actor, profile, dataset, bound, false, false, None)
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
                        ReportDataType::Decimal => report_scalar::Value::Decimal(
                            common::decimal::format_decimal(
                                &common::decimal::parse_decimal_exact(&text).map_err(Status::out_of_range)?,
                            ),
                        ),
                        ReportDataType::Date => report_scalar::Value::Date(text),
                        ReportDataType::Timestamp => report_scalar::Value::Timestamp(text),
                        ReportDataType::Boolean => {
                            report_scalar::Value::Boolean(text.parse().map_err(|_| {
                                crate::i18n::status(
                                    tonic::Code::FailedPrecondition,
                                    "server-b6b92b502254",
                                )
                            })?)
                        }
                        ReportDataType::Unspecified => {
                            return Err(crate::i18n::status(
                                tonic::Code::FailedPrecondition,
                                "server-40bdaf61cf89",
                            ));
                        }
                    };
                    choices.push(parameters::parse_scalar(
                        &ReportScalar { value: Some(value) },
                        selected.kind,
                    )?);
                }
            }
            if query.truncated() {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-a295f485d148",
                ));
            }
            if selected
                .values
                .iter()
                .any(|value| !matches!(value, Scalar::Null) && !choices.contains(value))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b698b8191644",
                    &[("v0", format!("{}", parameter.label))],
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn execute_dataset(
        &self,
        actor: &Actor,
        request: ExecuteReportDatasetRequest,
    ) -> Result<ReceiverStream<Result<AnalyticsResultBatch, Status>>, Status> {
        let reference = request.asset.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7ea4f22928f8")
        })?;
        let purpose: ReportExecutionPurpose =
            enum_value(request.purpose, "execution purpose").map_err(Status::invalid_argument)?;
        let source = request.source.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-report-source-required")
        })?;
        check_source(source, purpose)?;
        let inline = matches!(source, Source::InlineDefinition(_));
        let (definition, snapshots) = match source {
            Source::InlineDefinition(definition) => inline_report(definition)?,
            Source::DraftRevision(revision) => {
                let asset = store::load(&self.pool, reference).await?;
                actor.require_edit(&asset)?;
                store::check_revision(&asset, *revision)?;
                let snapshots = self.snapshots(&reference.profile_name, &asset.draft, true).await?;
                (asset.draft.0, snapshots)
            }
            Source::PublishedVersion(version) => {
                let asset = store::load(&self.pool, reference).await?;
                let published = self
                    .published_report(actor, &reference.profile_name, &asset)
                    .await?;
                if *version != asset.published_version as u64 {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-13af05cc1ea0",
                    ));
                }
                (published.definition.0, published.datasets.0)
            }
        };
        if !inline {
            reporting::validate_definition(&definition).map_err(Status::failed_precondition)?;
        }
        let (dataset, values) = match definition.content.as_ref().ok_or_else(|| {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-509d45729b6c")
        })? {
            report_definition::Content::Dataset(dataset) => {
                if !request.dataset_id.is_empty() && request.dataset_id != reference.asset_id {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-8b1adf3507fa",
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
                        crate::i18n::status(tonic::Code::PermissionDenied, "server-d470307fd580")
                    })?;
                let parameters = dashboard_parameters(dashboard);
                let values = parameters::resolve(&parameters, &request.filters, actor.today, true)?;
                parameters::validate_period(
                    dashboard,
                    &values,
                    dashboard
                        .panels
                        .iter()
                        .any(|panel| panel.dataset_id == request.dataset_id),
                )?;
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
                request.view_period.as_ref(),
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
    fn viewing_period_requires_opt_in_and_canonical_ordered_dates() {
        let mut dataset = ReportDatasetDefinition::default();
        let range = ReportViewPeriod {
            start: "2024-02-29".into(),
            end: "2024-02-29".into(),
        };
        assert!(view_date_filter(&dataset, None).unwrap().is_none());
        assert!(view_date_filter(&dataset, Some(&range)).is_err());
        dataset.view_date = Some(ReportViewDate {
            table_name: "Invoices".into(),
            column_name: "Issued".into(),
        });
        let before = dataset.clone();
        let filter = view_date_filter(&dataset, Some(&range)).unwrap().unwrap();
        assert_eq!(filter.start, filter.end);
        for (start, end) in [
            ("2023-02-29", "2023-03-01"),
            ("29-02-2024", "2024-03-01"),
            ("2024-03-02", "2024-03-01"),
            ("", "2024-03-01"),
        ] {
            assert!(
                view_date_filter(
                    &dataset,
                    Some(&ReportViewPeriod {
                        start: start.into(),
                        end: end.into()
                    })
                )
                .is_err()
            );
        }
        assert!(view_date_filter(&dataset, None).unwrap().is_none());
        assert_eq!(dataset, before);
    }

    #[test]
    fn viewing_period_mapping_uses_accessible_date_aliases_and_referenced_tables() {
        use crate::analytics::catalog::{AnalyticsColumnMetadata, AnalyticsTableMetadata};
        let view_date = |dataset: &ReportDatasetDefinition, tables: &[AnalyticsTableMetadata]| {
            let query = validate_sql(dataset).unwrap();
            validate_view_date(dataset, &query, tables)
        };
        let mut dataset = ReportDatasetDefinition {
            sql: "SELECT SUM(1) FROM \"Invoices\"".into(),
            view_date: Some(ReportViewDate {
                table_name: "Invoices".into(),
                column_name: "Issued".into(),
            }),
            ..Default::default()
        };
        let tables = [AnalyticsTableMetadata {
            id: 1,
            table_name: "Invoices".into(),
            physical_schema: "profile".into(),
            source: None,
            links: vec![],
            excluded_money_columns: vec![],
            columns: vec![AnalyticsColumnMetadata {
                physical_name: "1".into(),
                display_name: "Issued".into(),
                field_type: FieldType::Date,
                rounding: common::money::MoneyRounding::None,
                currency: None,
                option_aliases: HashMap::new(),
            }],
        }];
        assert!(view_date(&dataset, &tables).is_ok());
        assert!(view_date(&dataset, &[]).is_err());
        dataset.view_date.as_mut().unwrap().column_name = "1".into();
        assert!(view_date(&dataset, &tables).is_err());
        dataset.view_date.as_mut().unwrap().column_name = "Issued".into();
        dataset.sql = "SELECT 1".into();
        assert!(view_date(&dataset, &tables).is_err());
        dataset.sql = "WITH \"Invoices\" AS (SELECT 1 AS x) SELECT * FROM \"Invoices\"".into();
        assert!(view_date(&dataset, &tables).is_err());
    }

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
    fn temporary_reports_use_their_inline_queries() {
        let mut definition = ReportDefinition {
            schema_version: 1,
            content: Some(report_definition::Content::Dashboard(
                ReportDashboardDefinition {
                    title: "Temporary".into(),
                    queries: vec![ReportQuery {
                        key: "totals".into(),
                        definition: Some(ReportDatasetDefinition {
                            title: "Totals".into(),
                            sql: "SELECT 1 AS total".into(),
                            ..Default::default()
                        }),
                    }],
                    ..Default::default()
                },
            )),
        };
        let (copy, snapshots) = inline_report(&definition).unwrap();
        assert_eq!(copy, definition);
        assert_eq!(snapshots[0].dataset_id, "totals");
        assert_eq!(snapshots[0].version, 0);
        let Some(report_definition::Content::Dashboard(dashboard)) = &mut definition.content else {
            unreachable!()
        };
        dashboard.dataset_versions.push(ReportDatasetVersionRef {
            dataset_id: "private".into(),
            version: 1,
        });
        assert!(inline_report(&definition).is_err());
    }

    #[test]
    fn a_draft_a_published_version_and_an_unsaved_definition_have_their_own_purposes() {
        use ReportExecutionPurpose::{Drill, Export, Preview, Unspecified, View};
        for (source, allowed) in [
            (Source::DraftRevision(3), &[Preview][..]),
            (Source::PublishedVersion(3), &[View, Export, Drill]),
            (Source::InlineDefinition(ReportDefinition::default()), &[Preview, Export]),
        ] {
            for purpose in [Unspecified, View, Preview, Export, Drill] {
                let checked = check_source(&source, purpose);
                assert_eq!(checked.is_ok(), allowed.contains(&purpose), "{source:?} {purpose:?}");
                if let Err(error) = checked {
                    assert_eq!(error.code(), tonic::Code::InvalidArgument);
                }
            }
        }
    }
}
