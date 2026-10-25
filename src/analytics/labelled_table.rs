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
use datafusion::common::{DataFusionError, Result, Statistics};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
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
        projection: Option<&Vec<usize>>,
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

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        self.input.partition_statistics(partition)
    }
}
