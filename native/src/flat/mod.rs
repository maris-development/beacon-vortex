//! The `vortex` format: flat Vortex files.

mod filter;
mod schema_copy;
mod stats;

use std::sync::Arc;

use async_trait::async_trait;
use beacon_plugin_sdk::datafusion::arrow::datatypes::SchemaRef;
use beacon_plugin_sdk::datafusion::common::Statistics;
use beacon_plugin_sdk::datafusion::error::Result;
use beacon_plugin_sdk::datafusion::execution::SendableRecordBatchStream;
use beacon_plugin_sdk::file_format::{FormatReader, ScanRequest, WriteRequest};
use beacon_plugin_sdk::object_store::store::{ObjectMeta, ObjectStore};

use self::filter::pushdown;
use self::schema_copy::{SCHEMA_KEY, encode_schema, restore_metadata};
use self::stats::file_statistics;
use crate::nd::kind::{FileKind, check_kind};
use crate::scan::{scan, target_schema};
use crate::session::{file_schema, open_file};
use crate::write::write_file;

/// The `vortex` format: reads and writes flat Vortex files.
#[derive(Debug, Default)]
pub(crate) struct VortexReader;

impl VortexReader {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[async_trait]
impl FormatReader for VortexReader {
    async fn infer_schema(
        &self,
        store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
    ) -> Result<SchemaRef> {
        let file = open_file(&store, object).await?;
        let schema = file_schema(&file)?;
        check_kind(FileKind::Flat, &file, &schema, &object.location)?;
        let stored = file
            .metadata_segment(SCHEMA_KEY)
            .map(|bytes| bytes.as_slice());
        Ok(Arc::new(restore_metadata(&schema, stored)))
    }

    /// The row count and the null counts. Beacon does not call this method yet.
    async fn infer_stats(
        &self,
        store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
        table_schema: SchemaRef,
    ) -> Result<Option<Statistics>> {
        let file = open_file(&store, object).await?;
        Ok(Some(file_statistics(&file, &table_schema)))
    }

    async fn open(
        &self,
        store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
        request: ScanRequest,
    ) -> Result<SendableRecordBatchStream> {
        let file = open_file(&store, object).await?;
        let file_schema = file_schema(&file)?;
        check_kind(FileKind::Flat, &file, &file_schema, &object.location)?;
        // Beacon fills a column that this file does not have with nulls.
        let target = Arc::new(target_schema(&request.schema, &file_schema));
        let pushdown = pushdown(
            &request.filters,
            &request.schema,
            &file_schema,
            request.limit,
        );
        scan(
            &file,
            &file_schema,
            target,
            pushdown.filter,
            pushdown.limit,
            request.batch_size,
        )
    }

    /// Writes one output file. Beacon calls this method one time for each file of a `COPY`.
    async fn write(
        &self,
        store: Arc<dyn ObjectStore>,
        request: WriteRequest,
        input: SendableRecordBatchStream,
    ) -> Result<u64> {
        // A Vortex file keeps no Arrow metadata, so the footer gets a copy of the schema.
        let segments = vec![(SCHEMA_KEY.to_string(), encode_schema(&request.schema)?)];
        write_file(store, &request.path, request.schema, input, segments).await
    }
}

#[cfg(test)]
mod tests {
    use beacon_plugin_sdk::datafusion::arrow::datatypes::DataType;
    use beacon_plugin_sdk::file_format::FormatReader;

    use super::VortexReader;
    use crate::testutil::{
        block_on, memory_store, nd_batch, request, stations, write_flat, write_nd, write_rows,
    };

    #[test]
    fn the_flat_reader_refuses_an_nd_file() {
        block_on(async {
            let store = memory_store();
            let object = write_nd(&store, "nd.vortex", nd_batch(), Some(b"1")).await;
            let reader = VortexReader::new();
            let expected = "nd.vortex: the file holds beacon.nd columns, use the format vortex_nd";
            let error = reader
                .infer_schema(std::sync::Arc::clone(&store), &object)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            let Err(error) = reader.open(store, &object, request(vec![])).await else {
                panic!("expected an error");
            };
            assert!(error.to_string().contains(expected), "{error}");
        });
    }

    #[test]
    fn write_then_infer_schema_gives_plain_types() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let schema = VortexReader::new()
                .infer_schema(store, &object)
                .await
                .unwrap();
            let types: Vec<_> = schema
                .fields()
                .iter()
                .map(|f| (f.name().as_str(), f.data_type().clone()))
                .collect();
            assert_eq!(
                types,
                [
                    ("station", DataType::Utf8),
                    ("depth", DataType::Int32),
                    ("lon", DataType::Float64)
                ]
            );
        });
    }

    #[test]
    fn write_returns_the_row_count() {
        block_on(async {
            let store = memory_store();
            let batch = stations();
            let (rows, _) = write_rows(&store, "a.vortex", batch.schema(), vec![batch]).await;
            assert_eq!(rows, 3);
        });
    }

    #[test]
    fn an_empty_input_gives_a_file_with_zero_rows() {
        block_on(async {
            let store = memory_store();
            let (rows, object) = write_rows(&store, "a.vortex", stations().schema(), vec![]).await;
            assert_eq!(rows, 0);
            let schema = VortexReader::new()
                .infer_schema(store, &object)
                .await
                .unwrap();
            assert_eq!(schema.fields().len(), 3);
        });
    }
}
