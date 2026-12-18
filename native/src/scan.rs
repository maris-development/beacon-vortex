//! The scan of one file. Both formats use it.

use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use beacon_plugin_sdk::datafusion::arrow::compute::cast;
use beacon_plugin_sdk::datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use beacon_plugin_sdk::datafusion::error::{DataFusionError, Result};
use beacon_plugin_sdk::datafusion::execution::SendableRecordBatchStream;
use beacon_plugin_sdk::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{StreamExt, TryStreamExt};
use vortex::dtype::{FieldName, FieldNames};
use vortex::expr::{Expression, root, select};
use vortex::file::VortexFile;
use vortex::layout::scan::split_by::SplitBy;

use crate::session::external;

/// The fields of `request` that `file` has by name, in request order.
pub(crate) fn target_schema(request: &Schema, file: &Schema) -> Schema {
    let fields: Vec<Field> = request
        .fields()
        .iter()
        .filter(|field| file.field_with_name(field.name()).is_ok())
        .map(|field| field.as_ref().clone())
        .collect();
    Schema::new(fields)
}

/// Scans the columns of `target` from `file`.
///
/// `file_schema` is the plain schema of the file. A column with a different type in
/// `target` is cast. `limit` counts the rows after `filter`.
pub(crate) fn scan(
    file: &VortexFile,
    file_schema: &Schema,
    target: SchemaRef,
    filter: Option<Expression>,
    limit: Option<usize>,
    batch_size: usize,
) -> Result<SendableRecordBatchStream> {
    let names = target
        .fields()
        .iter()
        .map(|field| FieldName::from(field.name().as_str()));
    let projection = select(FieldNames::from_iter(names), root())
        .bind(file.dtype())
        .and_then(|projection| projection.optimize_recursive())
        .map_err(external)?;
    let filter = filter
        .map(|filter| filter.bind(file.dtype())?.optimize_recursive())
        .transpose()
        .map_err(external)?;
    let builder = file
        .scan()
        .map_err(external)?
        .with_projection(projection)
        .with_some_filter(filter)
        .with_some_limit(limit.map(|limit| limit as u64))
        .with_split_by(SplitBy::RowCount(batch_size.max(1)))
        .with_ordered(true);

    if target.fields().is_empty() {
        // A batch with no columns must carry its row count.
        let schema = Arc::clone(&target);
        let batches = builder
            .map(|chunk| Ok(chunk.len()))
            .into_stream()
            .map_err(external)?
            .map(move |rows| {
                let options =
                    RecordBatchOptions::new().with_row_count(Some(rows.map_err(external)?));
                Ok(RecordBatch::try_new_with_options(
                    Arc::clone(&schema),
                    Vec::new(),
                    &options,
                )?)
            });
        return Ok(Box::pin(RecordBatchStreamAdapter::new(target, batches)));
    }

    // Vortex exports a column to the file type. Arrow casts it to the requested type.
    let exported: Vec<Field> = target
        .fields()
        .iter()
        .map(|field| match file_schema.field_with_name(field.name()) {
            Ok(file_field) if file_field.data_type() != field.data_type() => file_field.clone(),
            _ => field.as_ref().clone(),
        })
        .collect();
    let schema = Arc::clone(&target);
    let batches = builder
        .into_record_batch_stream(Arc::new(Schema::new(exported)))
        .map_err(external)?
        .map_err(DataFusionError::from)
        .map(move |batch| {
            let batch = batch?;
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| {
                    if column.data_type() == field.data_type() {
                        Ok(Arc::clone(column))
                    } else {
                        cast(column, field.data_type())
                    }
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        });
    Ok(Box::pin(RecordBatchStreamAdapter::new(target, batches)))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::array::ListBuilder;
    use beacon_plugin_sdk::datafusion::arrow::array::StringBuilder;
    use beacon_plugin_sdk::datafusion::arrow::array::{
        Array, ArrayRef, AsArray, ListArray, RecordBatch,
    };
    use beacon_plugin_sdk::datafusion::arrow::datatypes::{
        DataType, Field, Int32Type, Int64Type, Schema,
    };
    use beacon_plugin_sdk::file_format::FormatReader;

    use crate::flat::VortexReader;
    use crate::testutil::{block_on, concat, memory_store, read, request, stations, write_flat};

    fn strings(column: &ArrayRef) -> Vec<Option<String>> {
        let column = column.as_string::<i32>();
        column.iter().map(|v| v.map(str::to_string)).collect()
    }

    #[test]
    fn open_gives_the_wanted_columns_in_request_order() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let request = request(vec![
                Field::new("depth", DataType::Int32, true),
                Field::new("station", DataType::Utf8, true),
                Field::new("missing", DataType::Float64, true),
            ]);
            let batch = concat(&read(&VortexReader::new(), &store, &object, request).await);
            let schema = batch.schema();
            let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, ["depth", "station"]);
            let depth: Vec<_> = batch.column(0).as_primitive::<Int32Type>().iter().collect();
            assert_eq!(depth, [Some(40), None, Some(8)]);
            let station = strings(batch.column(1));
            assert_eq!(station, ["A", "B", "C"].map(|v| Some(v.to_string())));
        });
    }

    #[test]
    fn open_splits_by_the_batch_size() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let mut request = request(vec![Field::new("depth", DataType::Int32, true)]);
            request.batch_size = 2;
            let batches = read(&VortexReader::new(), &store, &object, request).await;
            let rows: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
            assert_eq!(rows, [2, 1]);
        });
    }

    #[test]
    fn open_with_no_columns_gives_the_row_count() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let batches = read(&VortexReader::new(), &store, &object, request(vec![])).await;
            assert!(batches.iter().all(|batch| batch.num_columns() == 0));
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        });
    }

    #[test]
    fn open_casts_to_the_requested_type() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let request = request(vec![Field::new("depth", DataType::Int64, true)]);
            let batch = concat(&read(&VortexReader::new(), &store, &object, request).await);
            let depth: Vec<_> = batch.column(0).as_primitive::<Int64Type>().iter().collect();
            assert_eq!(depth, [Some(40), None, Some(8)]);
        });
    }

    #[test]
    fn open_returns_nested_plain_types() {
        block_on(async {
            let mut tags = ListBuilder::new(StringBuilder::new());
            tags.append_value([Some("x"), Some("y")]);
            tags.append_value([] as [Option<&str>; 0]);
            tags.append_null();
            let tags: ListArray = tags.finish();
            let item = Arc::new(Field::new("item", DataType::Utf8, true));
            let schema = Arc::new(Schema::new(vec![Field::new(
                "tags",
                DataType::List(Arc::clone(&item)),
                true,
            )]));
            let written =
                RecordBatch::try_new(schema, vec![Arc::new(tags.clone()) as ArrayRef]).unwrap();
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![written]).await;
            let reader = VortexReader::new();
            let schema = reader
                .infer_schema(Arc::clone(&store), &object)
                .await
                .unwrap();
            assert_eq!(schema.field(0).data_type(), &DataType::List(item));
            let request = request(schema.fields().iter().map(|f| f.as_ref().clone()).collect());
            let batch = concat(&read(&reader, &store, &object, request).await);
            let read_tags = batch.column(0).as_list::<i32>();
            assert_eq!(read_tags.len(), 3);
            assert_eq!(
                strings(&read_tags.value(0)),
                ["x", "y"].map(|v| Some(v.to_string()))
            );
            assert_eq!(read_tags.value(1).len(), 0);
            assert!(read_tags.is_null(2));
        });
    }

    #[test]
    fn open_keeps_the_metadata_of_the_request_fields() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let metadata = HashMap::from([("k".to_string(), "v".to_string())]);
            let field = Field::new("station", DataType::Utf8, true).with_metadata(metadata.clone());
            let batches = read(&VortexReader::new(), &store, &object, request(vec![field])).await;
            assert_eq!(batches[0].schema().field(0).metadata(), &metadata);
        });
    }
}
