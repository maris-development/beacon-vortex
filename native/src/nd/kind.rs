//! Finds the kind of a Vortex file: flat or nd.

use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Schema};
use beacon_plugin_sdk::datafusion::common::exec_err;
use beacon_plugin_sdk::datafusion::error::Result;
use beacon_plugin_sdk::object_store::store::path::Path;
use vortex::file::VortexFile;

/// The footer key that marks an nd file. Its value is the layout version.
pub(crate) const ND_KEY: &str = "beacon.nd";

/// The nd file layout version that this plugin reads.
pub(crate) const ND_VERSION: &[u8] = b"1";

/// What the columns of a file hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileKind {
    /// Normal columns, one row per record.
    Flat,
    /// `beacon.nd` structs, one row per nd batch.
    Nd,
}

/// The item type of a list type of each variant.
fn list_item(data_type: &DataType) -> Option<&DataType> {
    match data_type {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => Some(item.data_type()),
        _ => None,
    }
}

/// True for a struct with exactly the fields of the `beacon.nd` encoding.
///
/// A Vortex file keeps no extension mark, so the shape identifies an nd column.
pub(crate) fn has_nd_shape(data_type: &DataType) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    let item = |name: &str| {
        let (_, field) = fields.find(name)?;
        list_item(field.data_type())
    };
    fields.len() == 3
        && item("values").is_some()
        && item("dim_sizes").is_some_and(DataType::is_integer)
        && item("dim_names").is_some_and(|names| {
            matches!(
                names,
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        })
}

/// The kind of a file with the columns of `schema` and the footer value `mark`.
///
/// The error is the reason why the file is not valid.
pub(crate) fn file_kind(
    schema: &Schema,
    mark: Option<&[u8]>,
) -> std::result::Result<FileKind, String> {
    if let Some(version) = mark
        && version != ND_VERSION
    {
        let version = String::from_utf8_lossy(version);
        return Err(format!("the beacon.nd version {version} is not supported"));
    }
    let plain = schema
        .fields()
        .iter()
        .find(|field| !has_nd_shape(field.data_type()));
    match plain {
        None if schema.fields().is_empty() => Ok(FileKind::Flat),
        None => Ok(FileKind::Nd),
        Some(field) => {
            let shaped = schema.fields().len() > 1
                && schema.fields().iter().any(|f| has_nd_shape(f.data_type()));
            if shaped || mark.is_some() {
                let name = field.name();
                Err(format!(
                    "the column {name} does not have the beacon.nd shape"
                ))
            } else {
                Ok(FileKind::Flat)
            }
        }
    }
}

/// Returns an error if `file` does not have the kind `expected`.
///
/// `schema` is the Arrow schema of the file.
pub(crate) fn check_kind(
    expected: FileKind,
    file: &VortexFile,
    schema: &Schema,
    location: &Path,
) -> Result<()> {
    let mark = file.metadata_segment(ND_KEY).map(|mark| mark.as_slice());
    match (file_kind(schema, mark), expected) {
        (Ok(found), expected) if found == expected => Ok(()),
        (Ok(FileKind::Nd), _) => {
            exec_err!("{location}: the file holds beacon.nd columns, use the format vortex_nd")
        }
        (Ok(FileKind::Flat), _) => {
            exec_err!("{location}: the file holds no beacon.nd columns, use the format vortex")
        }
        (Err(reason), _) => exec_err!("{location}: {reason}"),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema};

    use super::{FileKind, file_kind, has_nd_shape};
    use crate::testutil::{nd_batch, stations};

    fn list(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    fn shape(sizes: DataType, names: DataType) -> Vec<Field> {
        vec![
            Field::new("values", list(DataType::Float64), false),
            Field::new("dim_sizes", list(sizes), false),
            Field::new("dim_names", list(names), false),
        ]
    }

    #[test]
    fn no_columns_is_flat() {
        assert_eq!(file_kind(&Schema::empty(), None), Ok(FileKind::Flat));
    }

    #[test]
    fn plain_columns_are_flat() {
        assert_eq!(file_kind(&stations().schema(), None), Ok(FileKind::Flat));
    }

    #[test]
    fn nd_columns_with_the_mark_are_nd() {
        assert_eq!(
            file_kind(&nd_batch().schema(), Some(b"1")),
            Ok(FileKind::Nd)
        );
    }

    #[test]
    fn nd_columns_without_the_mark_are_nd() {
        assert_eq!(file_kind(&nd_batch().schema(), None), Ok(FileKind::Nd));
    }

    #[test]
    fn a_mix_is_invalid() {
        let nd = nd_batch().schema();
        let schema = Schema::new(vec![
            nd.field(0).clone(),
            Field::new("depth", DataType::Int32, true),
        ]);
        let reason = file_kind(&schema, None).unwrap_err();
        assert!(
            reason.contains("the column depth does not have the beacon.nd shape"),
            "{reason}"
        );
    }

    #[test]
    fn the_mark_on_plain_columns_is_invalid() {
        let reason = file_kind(&stations().schema(), Some(b"1")).unwrap_err();
        assert!(reason.contains("the column station"), "{reason}");
    }

    #[test]
    fn an_unknown_version_is_invalid() {
        let reason = file_kind(&nd_batch().schema(), Some(b"2")).unwrap_err();
        assert!(reason.contains("version 2 is not supported"), "{reason}");
    }

    #[test]
    fn the_shape_accepts_list_and_string_variants() {
        let fields = shape(DataType::Int64, DataType::Utf8View);
        assert!(has_nd_shape(&DataType::Struct(fields.into())));
    }

    #[test]
    fn the_shape_needs_the_exact_field_names() {
        let mut more = shape(DataType::UInt32, DataType::Utf8);
        more.push(Field::new("extra", DataType::Int32, true));
        assert!(!has_nd_shape(&DataType::Struct(more.into())));
        let mut less = shape(DataType::UInt32, DataType::Utf8);
        less.pop();
        assert!(!has_nd_shape(&DataType::Struct(less.into())));
        assert!(!has_nd_shape(&DataType::Float64));
    }

    #[test]
    fn the_shape_needs_integer_sizes_and_string_names() {
        let sizes = shape(DataType::Float64, DataType::Utf8);
        assert!(!has_nd_shape(&DataType::Struct(sizes.into())));
        let names = shape(DataType::UInt32, DataType::Int32);
        assert!(!has_nd_shape(&DataType::Struct(names.into())));
    }
}
