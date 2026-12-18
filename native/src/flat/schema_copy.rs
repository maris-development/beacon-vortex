//! The copy of the Arrow schema in the footer of a flat file.
//!
//! A Vortex file keeps no Arrow metadata. The writer stores the schema in a footer
//! segment, and the reader puts the metadata back.

use std::io::Cursor;
use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema};
use beacon_plugin_sdk::datafusion::arrow::ipc::reader::StreamReader;
use beacon_plugin_sdk::datafusion::arrow::ipc::writer::StreamWriter;
use beacon_plugin_sdk::datafusion::error::Result;

use crate::types::plain_type;

/// The footer key of the schema copy. Its value is an Arrow IPC stream with no batches.
pub(crate) const SCHEMA_KEY: &str = "beacon.arrow_schema";

/// `schema` as the bytes of the footer segment.
pub(crate) fn encode_schema(schema: &Schema) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    StreamWriter::try_new(&mut bytes, schema)?.finish()?;
    Ok(bytes)
}

fn decode_schema(bytes: &[u8]) -> Option<Arc<Schema>> {
    let reader = StreamReader::try_new(Cursor::new(bytes), None).ok()?;
    Some(reader.schema())
}

/// `data_type` without the metadata of its nested fields.
fn bare_type(data_type: &DataType) -> DataType {
    let bare = |field: &Field| {
        let data_type = bare_type(field.data_type());
        let field = field.clone().with_metadata(Default::default());
        Arc::new(field.with_data_type(data_type))
    };
    match data_type {
        DataType::List(item) => DataType::List(bare(item)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(bare(item), *size),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(|f| bare(f)).collect()),
        other => other.clone(),
    }
}

/// `file` with the metadata of the schema copy in `stored`.
///
/// A column gets the metadata of the stored field with the same name and the same
/// plain type. The types and the nullability of the columns stay as the file has them.
/// With no copy, or with bytes that do not decode, the result is `file`.
pub(crate) fn restore_metadata(file: &Schema, stored: Option<&[u8]>) -> Schema {
    let Some(stored) = stored.and_then(decode_schema) else {
        return file.clone();
    };
    let fields: Vec<Field> = file
        .fields()
        .iter()
        .map(|column| {
            let column = column.as_ref();
            let Ok(field) = stored.field_with_name(column.name()) else {
                return column.clone();
            };
            // The plain type of the stored field also holds its nested metadata.
            let with_metadata = plain_type(field.data_type());
            if bare_type(&with_metadata) != bare_type(column.data_type()) {
                return column.clone();
            }
            column
                .clone()
                .with_data_type(with_metadata)
                .with_metadata(field.metadata().clone())
        })
        .collect();
    Schema::new(fields).with_metadata(stored.metadata().clone())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::array::{
        ArrayRef, BinaryArray, Int32Array, RecordBatch, StringArray, StructArray,
    };
    use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema};
    use beacon_plugin_sdk::file_format::FormatReader;
    use beacon_plugin_sdk::object_store::store::ObjectStoreExt;
    use beacon_plugin_sdk::object_store::store::path::Path;

    use super::{encode_schema, restore_metadata};
    use crate::flat::VortexReader;
    use crate::testutil::{block_on, memory_store, read, request, stations, stream_of, write_flat};
    use crate::write::write_file;

    fn metadata(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn geo_metadata() -> HashMap<String, String> {
        metadata(&[
            ("ARROW:extension:name", "geoarrow.wkb"),
            ("ARROW:extension:metadata", r#"{"crs":"EPSG:4326"}"#),
        ])
    }

    fn one(field: Field) -> Schema {
        Schema::new(vec![field])
    }

    fn stored(schema: &Schema) -> Vec<u8> {
        encode_schema(schema).unwrap()
    }

    #[test]
    fn field_and_schema_metadata_survive_a_write_and_a_read() {
        block_on(async {
            let fields = vec![
                Field::new("station", DataType::Utf8, true),
                Field::new("geom", DataType::Binary, true).with_metadata(geo_metadata()),
            ];
            let schema = Schema::new(fields).with_metadata(metadata(&[("source", "test")]));
            let columns: Vec<ArrayRef> = vec![
                Arc::new(StringArray::from(vec!["A"])),
                Arc::new(BinaryArray::from(vec![b"\x01".as_slice()])),
            ];
            let batch = RecordBatch::try_new(Arc::new(schema), columns).unwrap();
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![batch]).await;
            let schema = VortexReader::new()
                .infer_schema(store, &object)
                .await
                .unwrap();
            assert_eq!(schema.field(1).data_type(), &DataType::Binary);
            assert_eq!(schema.field(1).metadata(), &geo_metadata());
            assert!(schema.field(0).metadata().is_empty());
            assert_eq!(schema.metadata(), &metadata(&[("source", "test")]));
        });
    }

    #[test]
    fn a_file_without_the_segment_has_no_metadata() {
        block_on(async {
            let batch = stations();
            let field = batch.schema().field(0).as_ref().clone();
            let schema = Arc::new(Schema::new(vec![
                field.with_metadata(metadata(&[("k", "v")])),
            ]));
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(batch.column(0))]);
            let store = memory_store();
            let path = Path::from("a.vortex");
            let input = stream_of(Arc::clone(&schema), vec![batch.unwrap()]);
            write_file(Arc::clone(&store), &path, schema, input, Vec::new())
                .await
                .unwrap();
            let object = store.head(&path).await.unwrap();
            let schema = VortexReader::new()
                .infer_schema(store, &object)
                .await
                .unwrap();
            assert!(schema.field(0).metadata().is_empty());
            assert!(schema.metadata().is_empty());
        });
    }

    #[test]
    fn bad_bytes_are_ignored() {
        let file = one(Field::new("geom", DataType::Binary, true));
        assert_eq!(restore_metadata(&file, Some(b"junk")), file);
        assert_eq!(restore_metadata(&file, None), file);
    }

    #[test]
    fn a_different_type_gets_no_metadata() {
        let file = one(Field::new("geom", DataType::Binary, true));
        let other = one(Field::new("geom", DataType::Int32, true).with_metadata(geo_metadata()));
        assert_eq!(restore_metadata(&file, Some(&stored(&other))), file);
    }

    #[test]
    fn a_column_with_no_stored_field_gets_no_metadata() {
        let file = one(Field::new("geom", DataType::Binary, true));
        let other = one(Field::new("shape", DataType::Binary, true).with_metadata(geo_metadata()));
        assert_eq!(restore_metadata(&file, Some(&stored(&other))), file);
    }

    #[test]
    fn a_view_type_in_the_stored_schema_still_matches() {
        let file = one(Field::new("station", DataType::Utf8, true));
        let view =
            Field::new("station", DataType::Utf8View, true).with_metadata(metadata(&[("k", "v")]));
        let restored = restore_metadata(&file, Some(&stored(&one(view))));
        assert_eq!(restored.field(0).data_type(), &DataType::Utf8);
        assert_eq!(restored.field(0).metadata(), &metadata(&[("k", "v")]));
    }

    #[test]
    fn nested_field_metadata_is_restored() {
        let inner = |with: bool| {
            let a = Field::new("a", DataType::Int32, true);
            let a = if with {
                a.with_metadata(metadata(&[("k", "v")]))
            } else {
                a
            };
            Field::new("s", DataType::Struct(vec![a].into()), true)
        };
        let restored = restore_metadata(&one(inner(false)), Some(&stored(&one(inner(true)))));
        assert_eq!(restored, one(inner(true)));
    }

    #[test]
    fn a_column_with_nested_metadata_reads_with_its_inferred_type() {
        block_on(async {
            let a = Field::new("a", DataType::Int32, true).with_metadata(metadata(&[("k", "v")]));
            let fields: beacon_plugin_sdk::datafusion::arrow::datatypes::Fields = vec![a].into();
            let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
            let column: ArrayRef = Arc::new(StructArray::new(fields.clone(), vec![values], None));
            let schema = one(Field::new("s", DataType::Struct(fields), true));
            let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![column]).unwrap();
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![batch]).await;
            let reader = VortexReader::new();
            let inferred = reader
                .infer_schema(Arc::clone(&store), &object)
                .await
                .unwrap();
            assert_eq!(inferred.as_ref(), &schema);
            let fields = inferred
                .fields()
                .iter()
                .map(|f| f.as_ref().clone())
                .collect();
            let batches = read(&reader, &store, &object, request(fields)).await;
            assert_eq!(batches[0].schema().as_ref(), &schema);
            assert_eq!(batches[0].num_rows(), 2);
        });
    }

    #[test]
    fn the_nullability_comes_from_the_file() {
        let file = one(Field::new("geom", DataType::Binary, false));
        let other = one(Field::new("geom", DataType::Binary, true).with_metadata(geo_metadata()));
        let restored = restore_metadata(&file, Some(&stored(&other)));
        assert!(!restored.field(0).is_nullable());
        assert_eq!(restored.field(0).metadata(), &geo_metadata());
    }
}
