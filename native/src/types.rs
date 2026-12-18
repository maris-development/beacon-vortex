//! Plain Arrow types for the view and large types.

use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field};

/// `data_type` with `Utf8`, `Binary` and `List` for their view and large variants.
pub(crate) fn plain_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => DataType::List(Arc::new(plain_field(item))),
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(Arc::new(plain_field(item)), *size)
        }
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|field| plain_field(field)).collect())
        }
        other => other.clone(),
    }
}

/// `field` with its plain type. The name, the nullability and the metadata stay.
pub(crate) fn plain_field(field: &Field) -> Field {
    field.clone().with_data_type(plain_type(field.data_type()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field};

    use super::plain_type;

    fn list(item: DataType) -> DataType {
        DataType::List(Arc::new(Field::new("item", item, true)))
    }

    fn one_field_struct(data_type: DataType) -> DataType {
        DataType::Struct(vec![Field::new("a", data_type, true)].into())
    }

    #[test]
    fn plain_type_replaces_nested_view_types() {
        assert_eq!(plain_type(&list(DataType::Utf8View)), list(DataType::Utf8));
        assert_eq!(
            plain_type(&one_field_struct(DataType::BinaryView)),
            one_field_struct(DataType::Binary)
        );
        assert_eq!(plain_type(&DataType::LargeUtf8), DataType::Utf8);
        let view = DataType::ListView(Arc::new(Field::new("item", DataType::Int32, true)));
        assert_eq!(plain_type(&view), list(DataType::Int32));
    }
}
