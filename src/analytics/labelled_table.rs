//! A table whose source fields carry labels, such as the currency of a money
//! column.
//!
//! DataFusion keeps a label only when it sits on the field a plan reads: a
//! label added later, on an alias in a view, is in the logical plan but not
//! in the physical one, and an aggregate over it then fails. So the label goes
//! on the table itself, and its scan relabels each batch to match.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream, StatisticsArgs,
};
use futures::StreamExt;

/// Field metadata to add, keyed by field name.
pub(crate) type FieldLabels = HashMap<String, HashMap<String, String>>;

/// `schema` with each labelled field's metadata extended by its labels.
fn labelled(schema: &Schema, labels: &FieldLabels) -> SchemaRef {
    let fields = schema
        .fields()
        .iter()
        .map(|field| match labels.get(field.name()) {
            Some(label) => {
                let mut metadata = field.metadata().clone();
                metadata.extend(label.clone());
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            }
            None => Arc::clone(field),
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// A table provider whose fields carry `labels`; everything else is the
/// inner provider's own behaviour.
#[derive(Debug)]
pub(crate) struct LabelledTable {
    inner: Arc<dyn TableProvider>,
    labels: FieldLabels,
    schema: SchemaRef,
}

impl LabelledTable {
    pub(crate) fn new(inner: Arc<dyn TableProvider>, labels: FieldLabels) -> Self {
        let schema = labelled(&inner.schema(), &labels);
        Self {
            inner,
            labels,
            schema,
        }
    }
}

#[tonic::async_trait]
impl TableProvider for LabelledTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        let schema = labelled(&plan.schema(), &self.labels);
        Ok(Arc::new(LabelledScan::try_new(plan, schema)?))
    }
}

/// The inner scan with its batches carrying the labelled schema.
#[derive(Debug)]
struct LabelledScan {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl LabelledScan {
    fn try_new(input: Arc<dyn ExecutionPlan>, schema: SchemaRef) -> Result<Self> {
        let properties = input.properties().as_ref().clone();
        let eq_properties = properties.eq_properties.clone().with_new_schema(schema)?;
        Ok(Self {
            input,
            properties: Arc::new(properties.with_eq_properties(eq_properties)),
        })
    }
}

impl DisplayAs for LabelledScan {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LabelledScan")
    }
}

impl ExecutionPlan for LabelledScan {
    fn name(&self) -> &str {
        "LabelledScan"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children.pop().ok_or_else(|| {
            DataFusionError::Internal("LabelledScan needs its input".to_string())
        })?;
        Ok(Arc::new(Self::try_new(input, self.schema())?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let batches = self.input.execute(partition, context)?.map({
            let schema = Arc::clone(&schema);
            move |batch| {
                let batch = batch?;
                // The row count keeps batches of an empty projection.
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                RecordBatch::try_new_with_options(
                    Arc::clone(&schema),
                    batch.columns().to_vec(),
                    &options,
                )
                .map_err(DataFusionError::from)
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }
}

#[cfg(test)]
mod tests {
    use super::LabelledTable;
    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::catalog::TableProvider;
    use datafusion::common::stats::Precision;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::{
        ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions, StatisticsArgs,
        StatisticsContext, collect,
    };
    use datafusion::prelude::SessionContext;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// A scan of the labelled second column of three rows.
    async fn scan(context: &SessionContext) -> Arc<dyn ExecutionPlan> {
        let column = |name: &str| Field::new(name, DataType::Int64, false);
        let schema = Arc::new(Schema::new(vec![column("id"), column("weight")]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ],
        )
        .unwrap();
        let unit = HashMap::from([("unit".to_string(), "kg".to_string())]);
        let table = LabelledTable::new(
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
            HashMap::from([("weight".to_string(), unit)]),
        );
        table
            .scan(&context.state(), Some(&[1]), &[], None)
            .await
            .unwrap()
    }

    fn unit(schema: &Schema) -> Option<&str> {
        schema.field(0).metadata().get("unit").map(String::as_str)
    }

    #[tokio::test]
    async fn a_projected_scan_labels_its_batches() {
        let context = SessionContext::new();
        let plan = scan(&context).await;
        assert_eq!(unit(&plan.schema()), Some("kg"));
        let batches = collect(plan, context.task_ctx()).await.unwrap();
        assert_eq!(batches[0].num_columns(), 1);
        assert_eq!(unit(&batches[0].schema()), Some("kg"));
    }

    #[tokio::test]
    async fn a_scan_reports_the_row_count_of_its_input() {
        let plan = scan(&SessionContext::new()).await;
        let statistics = StatisticsContext::new()
            .compute(plan.as_ref(), &StatisticsArgs::new())
            .unwrap();
        assert_eq!(statistics.num_rows, Precision::Exact(3));
    }

    #[tokio::test]
    async fn a_scan_keeps_its_labels_when_its_input_is_replaced() {
        let plan = scan(&SessionContext::new()).await;
        let input = Arc::clone(plan.children()[0]);
        for mode in [ChildrenPropertiesMode::Keep, ChildrenPropertiesMode::Recompute] {
            let replaced = Arc::clone(&plan)
                .replace_children(vec![Arc::clone(&input)], ReplaceChildrenOptions::new(mode))
                .unwrap();
            assert_eq!(unit(&replaced.schema()), Some("kg"));
        }
    }
}
