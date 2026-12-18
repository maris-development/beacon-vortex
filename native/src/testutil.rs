//! Test helpers.
//!
//! The tests run without a Tokio runtime, as the plugin does in Beacon.

use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int32Array, RecordBatch, StringArray,
};
use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use beacon_plugin_sdk::datafusion::execution::SendableRecordBatchStream;
use beacon_plugin_sdk::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use beacon_plugin_sdk::file_format::{FormatReader, ScanRequest, WriteRequest};
use beacon_plugin_sdk::nd::encoding::{encode_nd_array, nd_encoded_field};
use beacon_plugin_sdk::nd::{Dimension, Dimensions, NdArrowArray};
use beacon_plugin_sdk::object_store::store::memory::InMemory;
use beacon_plugin_sdk::object_store::store::path::Path;
use beacon_plugin_sdk::object_store::store::{ObjectMeta, ObjectStore, ObjectStoreExt};
use futures::{TryStreamExt, stream};

use crate::flat::VortexReader;
use crate::nd::kind::ND_KEY;
use crate::write::write_file;

pub(crate) use futures::executor::block_on;

pub(crate) fn memory_store() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

pub(crate) fn stream_of(schema: SchemaRef, batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
    let batches = batches.into_iter().map(Ok);
    Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
}

/// Three rows: `station: Utf8`, `depth: Int32` with one null, `lon: Float64`.
pub(crate) fn stations() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("station", DataType::Utf8, true),
        Field::new("depth", DataType::Int32, true),
        Field::new("lon", DataType::Float64, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["A", "B", "C"])),
        Arc::new(Int32Array::from(vec![Some(40), None, Some(8)])),
        Arc::new(Float64Array::from(vec![4.1, 5.2, 6.3])),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Writes `batches` with the flat writer. Returns the row count and the object.
pub(crate) async fn write_rows(
    store: &Arc<dyn ObjectStore>,
    path: &str,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> (u64, ObjectMeta) {
    let path = Path::from(path);
    let request = WriteRequest {
        path: path.clone(),
        schema: Arc::clone(&schema),
        local_path: None,
    };
    let rows = VortexReader::new()
        .write(Arc::clone(store), request, stream_of(schema, batches))
        .await
        .unwrap();
    (rows, store.head(&path).await.unwrap())
}

/// Writes `batches` with the flat writer. The list must have one batch or more.
pub(crate) async fn write_flat(
    store: &Arc<dyn ObjectStore>,
    path: &str,
    batches: Vec<RecordBatch>,
) -> ObjectMeta {
    let schema = batches[0].schema();
    write_rows(store, path, schema, batches).await.1
}

/// A request for `fields` with no filters, no limit and a batch size of 8192.
pub(crate) fn request(fields: Vec<Field>) -> ScanRequest {
    ScanRequest {
        schema: Arc::new(Schema::new(fields)),
        filters: Vec::new(),
        limit: None,
        batch_size: 8192,
    }
}

/// Opens `object` and collects all batches.
pub(crate) async fn read(
    reader: &dyn FormatReader,
    store: &Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    request: ScanRequest,
) -> Vec<RecordBatch> {
    let stream = reader
        .open(Arc::clone(store), object, request)
        .await
        .unwrap();
    stream.try_collect().await.unwrap()
}

/// All batches as one batch. The list must have one batch or more.
pub(crate) fn concat(batches: &[RecordBatch]) -> RecordBatch {
    beacon_plugin_sdk::datafusion::arrow::compute::concat_batches(&batches[0].schema(), batches)
        .unwrap()
}

/// One `beacon.nd` column with one row per item of `arrays`.
fn nd_column(arrays: Vec<(ArrayRef, Dimensions)>) -> ArrayRef {
    let rows: Vec<ArrayRef> = arrays
        .into_iter()
        .map(|(values, dims)| encode_nd_array(&NdArrowArray::try_new(values, dims).unwrap()))
        .collect();
    let rows: Vec<&dyn Array> = rows.iter().map(|row| row.as_ref()).collect();
    beacon_plugin_sdk::datafusion::arrow::compute::concat(&rows).unwrap()
}

/// Two nd batches as two rows.
///
/// `temp: Float64` has the axes `time` (2) and `depth` (3), with the values 0 to 5
/// and then 6 to 11. `name: Utf8` has rank 0, with `a` and then `b`.
pub(crate) fn nd_batch() -> RecordBatch {
    let grid = || {
        Dimensions::try_new(vec![Dimension::new("time", 2), Dimension::new("depth", 3)]).unwrap()
    };
    let temp = |start: i32| -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(
            (start..start + 6).map(f64::from),
        ))
    };
    let name = |text: &str| -> ArrayRef { Arc::new(StringArray::from(vec![text])) };
    let columns = vec![
        nd_column(vec![(temp(0), grid()), (temp(6), grid())]),
        nd_column(vec![
            (name("a"), Dimensions::scalar()),
            (name("b"), Dimensions::scalar()),
        ]),
    ];
    let schema = Arc::new(Schema::new(vec![
        nd_encoded_field("temp", &DataType::Float64),
        nd_encoded_field("name", &DataType::Utf8),
    ]));
    RecordBatch::try_new(schema, columns).unwrap()
}

/// Writes an nd file. `mark` is the value of the `beacon.nd` footer key.
pub(crate) async fn write_nd(
    store: &Arc<dyn ObjectStore>,
    path: &str,
    batch: RecordBatch,
    mark: Option<&[u8]>,
) -> ObjectMeta {
    let path = Path::from(path);
    let schema = batch.schema();
    let segments = mark
        .map(|mark| (ND_KEY.to_string(), mark.to_vec()))
        .into_iter()
        .collect();
    let input = stream_of(Arc::clone(&schema), vec![batch]);
    write_file(Arc::clone(store), &path, schema, input, segments)
        .await
        .unwrap();
    store.head(&path).await.unwrap()
}
