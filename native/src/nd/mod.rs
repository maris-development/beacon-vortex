//! The `vortex_nd` format: Vortex files with `beacon.nd` columns.

pub(crate) mod kind;

use std::sync::Arc;

use async_trait::async_trait;
use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use beacon_plugin_sdk::datafusion::common::exec_err;
use beacon_plugin_sdk::datafusion::error::Result;
use beacon_plugin_sdk::datafusion::execution::SendableRecordBatchStream;
use beacon_plugin_sdk::file_format::{FormatReader, ScanRequest};
use beacon_plugin_sdk::nd::encoding::nd_encoded_field;
use beacon_plugin_sdk::object_store::store::{ObjectMeta, ObjectStore};
use vortex::file::VortexFile;

use self::kind::{FileKind, check_kind};
use crate::scan::scan;
use crate::session::{file_schema, open_file};

/// The rows of one output batch. One row is a full nd array, so a batch holds one.
const ND_BATCH_ROWS: usize = 1;

/// The `vortex_nd` format: reads Vortex files with `beacon.nd` columns.
#[derive(Debug, Default)]
pub(crate) struct VortexNdReader;

impl VortexNdReader {
    pub(crate) fn new() -> Self {
        Self
    }
}

/// The schema of an nd file, after the kind check.
fn nd_file_schema(file: &VortexFile, object: &ObjectMeta) -> Result<Schema> {
    let schema = file_schema(file)?;
    check_kind(FileKind::Nd, file, &schema, &object.location)?;
    Ok(schema)
}

/// The element type of an nd column: the item type of its `values` list.
fn element_type(column: &Field) -> Result<&DataType> {
    if let DataType::Struct(fields) = column.data_type()
        && let Some((_, values)) = fields.find("values")
        && let DataType::List(item) = values.data_type()
    {
        return Ok(item.data_type());
    }
    exec_err!("the column {} has no values list", column.name())
}

#[async_trait]
impl FormatReader for VortexNdReader {
    /// The element type of each column. Beacon makes the `beacon.nd` schema from it.
    async fn infer_schema(
        &self,
        store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
    ) -> Result<SchemaRef> {
        let file = open_file(&store, object).await?;
        let fields = nd_file_schema(&file, object)?
            .fields()
            .iter()
            .map(|column| {
                Ok(Field::new(
                    column.name(),
                    element_type(column)?.clone(),
                    true,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Schema::new(fields)))
    }

    /// Returns the `beacon.nd` structs of the file, one row per nd batch.
    async fn open(
        &self,
        store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
        request: ScanRequest,
    ) -> Result<SendableRecordBatchStream> {
        let file = open_file(&store, object).await?;
        let file_schema = nd_file_schema(&file, object)?;
        // Beacon casts the element type of the file to the type of the table.
        let fields = request
            .schema
            .fields()
            .iter()
            .filter_map(|field| file_schema.field_with_name(field.name()).ok())
            .map(|column| Ok(nd_encoded_field(column.name(), element_type(column)?)))
            .collect::<Result<Vec<_>>>()?;
        let target = Arc::new(Schema::new(fields));
        // A filter is about element values, and one row holds a full nd array.
        scan(&file, &file_schema, target, None, None, ND_BATCH_ROWS)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::array::{AsArray, RecordBatch};
    use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Float64Type, Schema};
    use beacon_plugin_sdk::datafusion::logical_expr::Operator;
    use beacon_plugin_sdk::datafusion::physical_expr::expressions::{binary, col, lit};
    use beacon_plugin_sdk::file_format::FormatReader;
    use beacon_plugin_sdk::nd::encoding::{decode_nd_array, is_nd_encoded};

    use super::VortexNdReader;
    use crate::testutil::{
        block_on, concat, memory_store, nd_batch, read, request, stations, write_flat, write_nd,
    };

    fn fields() -> Vec<Field> {
        vec![
            Field::new("temp", DataType::Float64, true),
            Field::new("name", DataType::Utf8, true),
        ]
    }

    /// The axes and the values of row `row` of the `temp` column of `batch`.
    fn temp(batch: &RecordBatch, row: usize) -> (Vec<(String, usize)>, Vec<f64>) {
        let index = batch.schema().index_of("temp").unwrap();
        let array = decode_nd_array(batch.column(index), row).unwrap();
        let dims = array
            .dims()
            .iter()
            .map(|dim| (dim.name().to_string(), dim.size()))
            .collect();
        let values = array.values().as_primitive::<Float64Type>();
        (dims, values.values().to_vec())
    }

    fn grid() -> Vec<(String, usize)> {
        vec![("time".to_string(), 2), ("depth".to_string(), 3)]
    }

    #[test]
    fn infer_schema_gives_the_element_types() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), Some(b"1")).await;
            let schema = VortexNdReader::new()
                .infer_schema(store, &object)
                .await
                .unwrap();
            assert_eq!(schema.as_ref(), &Schema::new(fields()));
        });
    }

    #[test]
    fn open_gives_beacon_nd_structs() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), Some(b"1")).await;
            let batches = read(&VortexNdReader::new(), &store, &object, request(fields())).await;
            let batch = concat(&batches);
            assert_eq!(batch.num_rows(), 2);
            assert!(batch.schema().fields().iter().all(|f| is_nd_encoded(f)));
            assert_eq!(
                temp(&batch, 0),
                (grid(), vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0])
            );
            let name = decode_nd_array(batch.column(1), 1).unwrap();
            assert_eq!(name.dims().rank(), 0);
            assert_eq!(name.values().as_string::<i32>().value(0), "b");
        });
    }

    #[test]
    fn open_gives_one_nd_array_per_batch() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), Some(b"1")).await;
            let batches = read(&VortexNdReader::new(), &store, &object, request(fields())).await;
            let rows: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
            assert_eq!(rows, [1, 1]);
        });
    }

    #[test]
    fn open_reads_a_file_without_the_mark() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), None).await;
            let batches = read(&VortexNdReader::new(), &store, &object, request(fields())).await;
            let expected: Vec<f64> = (6..12).map(f64::from).collect();
            assert_eq!(temp(&concat(&batches), 1), (grid(), expected));
        });
    }

    #[test]
    fn open_leaves_out_a_column_that_the_file_does_not_have() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), Some(b"1")).await;
            let request = request(vec![
                Field::new("name", DataType::Utf8, true),
                Field::new("missing", DataType::Int32, true),
                Field::new("temp", DataType::Float64, true),
            ]);
            let batches = read(&VortexNdReader::new(), &store, &object, request).await;
            let schema = batches[0].schema();
            let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, ["name", "temp"]);
        });
    }

    #[test]
    fn open_ignores_filters_and_the_limit() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), Some(b"1")).await;
            let schema = Schema::new(fields());
            let filter = binary(
                col("temp", &schema).unwrap(),
                Operator::Gt,
                lit(100.0),
                &schema,
            );
            let mut request = request(fields());
            request.filters = vec![filter.unwrap()];
            request.limit = Some(1);
            let batches = read(&VortexNdReader::new(), &store, &object, request).await;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        });
    }

    #[test]
    fn an_nd_file_with_zero_rows_reads_as_empty() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch().slice(0, 0), Some(b"1")).await;
            let reader = VortexNdReader::new();
            let schema = reader
                .infer_schema(Arc::clone(&store), &object)
                .await
                .unwrap();
            assert_eq!(schema.as_ref(), &Schema::new(fields()));
            let batches = read(&reader, &store, &object, request(fields())).await;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
        });
    }

    #[test]
    fn the_nd_reader_refuses_a_flat_file() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let reader = VortexNdReader::new();
            let expected = "a.vortex: the file holds no beacon.nd columns, use the format vortex";
            let error = reader
                .infer_schema(Arc::clone(&store), &object)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            let Err(error) = reader.open(store, &object, request(fields())).await else {
                panic!("expected an error");
            };
            assert!(error.to_string().contains(expected), "{error}");
        });
    }

    /// Writes the sample file for the manual check in a Beacon server.
    ///
    /// Set `VORTEX_ND_SAMPLE_DIR` to an existing directory, then run the ignored tests.
    #[test]
    #[ignore = "writes the nd sample file for the manual check"]
    fn write_the_nd_sample_file() {
        use beacon_plugin_sdk::object_store::store::ObjectStore;
        use beacon_plugin_sdk::object_store::store::local::LocalFileSystem;

        let directory = std::env::var("VORTEX_ND_SAMPLE_DIR").expect("set VORTEX_ND_SAMPLE_DIR");
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(directory).unwrap());
        block_on(write_nd(&store, "sample_nd.vortex", nd_batch(), Some(b"1")));
    }
}
