//! Converts the filters of a request to one Vortex filter.

use std::sync::Arc;

use beacon_plugin_sdk::datafusion::arrow::datatypes::Schema;
use beacon_plugin_sdk::datafusion::physical_expr::PhysicalExpr;
use beacon_plugin_sdk::datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns};
use vortex::expr::{Expression, and_collect};
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};

use crate::session::session;

/// What the Vortex scan can apply.
pub(crate) struct Pushdown {
    /// The filters that Vortex applies, as one expression.
    pub(crate) filter: Option<Expression>,
    /// The row limit. It is `None` when a filter was skipped.
    pub(crate) limit: Option<usize>,
}

/// Converts `filters` for a scan of a file with the schema `file`.
///
/// The filters are hints, so a filter that Vortex cannot apply is skipped. Then the
/// limit is not pushed, because Beacon applies that filter after the scan.
pub(crate) fn pushdown(
    filters: &[Arc<dyn PhysicalExpr>],
    request: &Schema,
    file: &Schema,
    limit: Option<usize>,
) -> Pushdown {
    let converter = DefaultExpressionConverter::new(session().clone());
    let converted: Vec<Expression> = filters
        .iter()
        .filter_map(|filter| convert(&converter, filter, request, file))
        .collect();
    let all = converted.len() == filters.len();
    Pushdown {
        filter: and_collect(converted),
        limit: if all { limit } else { None },
    }
}

/// `filter` as a Vortex expression, or `None` if Vortex cannot apply it to the file.
fn convert(
    converter: &DefaultExpressionConverter,
    filter: &Arc<dyn PhysicalExpr>,
    request: &Schema,
    file: &Schema,
) -> Option<Expression> {
    // The filter has the types of the request. The file must have the same types.
    let same_types = collect_columns(filter).iter().all(|column| {
        match (
            request.field_with_name(column.name()),
            file.field_with_name(column.name()),
        ) {
            (Ok(wanted), Ok(found)) => wanted.data_type() == found.data_type(),
            _ => false,
        }
    });
    if !same_types {
        return None;
    }
    let filter = reassign_expr_columns(Arc::clone(filter), file).ok()?;
    converter.try_convert(&filter, file).ok().flatten()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::array::RecordBatch;
    use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema};
    use beacon_plugin_sdk::datafusion::logical_expr::Operator;
    use beacon_plugin_sdk::datafusion::physical_expr::PhysicalExpr;
    use beacon_plugin_sdk::datafusion::physical_expr::expressions::{binary, col, lit};
    use beacon_plugin_sdk::datafusion::scalar::ScalarValue;

    use crate::flat::VortexReader;
    use crate::testutil::{block_on, memory_store, read, request, stations, write_flat};

    fn fields(depth: DataType) -> Vec<Field> {
        vec![
            Field::new("station", DataType::Utf8, true),
            Field::new("depth", depth, true),
            Field::new("lon", DataType::Float64, true),
        ]
    }

    /// `column <operator> value` against the fields of `fields(depth)`.
    fn filter(
        depth: DataType,
        column: &str,
        operator: Operator,
        value: ScalarValue,
    ) -> Arc<dyn PhysicalExpr> {
        let schema = Schema::new(fields(depth));
        binary(col(column, &schema).unwrap(), operator, lit(value), &schema).unwrap()
    }

    /// The Vortex converter does not support `IS DISTINCT FROM`.
    fn unsupported() -> Arc<dyn PhysicalExpr> {
        let value = ScalarValue::Int32(Some(40));
        filter(DataType::Int32, "depth", Operator::IsDistinctFrom, value)
    }

    /// The row count of a scan of the sample file with `filters` and `limit`.
    fn rows(depth: DataType, filters: Vec<Arc<dyn PhysicalExpr>>, limit: Option<usize>) -> usize {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let mut request = request(fields(depth));
            request.filters = filters;
            request.limit = limit;
            let batches = read(&VortexReader::new(), &store, &object, request).await;
            batches.iter().map(RecordBatch::num_rows).sum()
        })
    }

    #[test]
    fn a_supported_filter_reduces_the_rows() {
        let value = ScalarValue::Int32(Some(10));
        let filter = filter(DataType::Int32, "depth", Operator::Gt, value);
        assert_eq!(rows(DataType::Int32, vec![filter], None), 1);
    }

    #[test]
    fn an_unsupported_filter_returns_all_rows() {
        assert_eq!(rows(DataType::Int32, vec![unsupported()], None), 3);
    }

    #[test]
    fn a_filter_on_a_different_type_is_skipped() {
        let value = ScalarValue::Int64(Some(10));
        let filter = filter(DataType::Int64, "depth", Operator::Gt, value);
        assert_eq!(rows(DataType::Int64, vec![filter], None), 3);
    }

    #[test]
    fn the_limit_is_pushed_with_converted_filters() {
        let value = ScalarValue::Float64(Some(4.0));
        let filter = filter(DataType::Int32, "lon", Operator::Gt, value);
        assert_eq!(rows(DataType::Int32, vec![filter], Some(2)), 2);
    }

    #[test]
    fn the_limit_is_not_pushed_with_a_skipped_filter() {
        assert_eq!(rows(DataType::Int32, vec![unsupported()], Some(1)), 3);
    }

    #[test]
    fn the_limit_is_pushed_without_filters() {
        assert_eq!(rows(DataType::Int32, vec![], Some(1)), 1);
    }

    #[test]
    fn a_filter_on_a_column_that_the_file_does_not_have_is_skipped() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let fields = vec![
                Field::new("station", DataType::Utf8, true),
                Field::new("missing", DataType::Int32, true),
            ];
            let schema = Schema::new(fields.clone());
            let value = lit(ScalarValue::Int32(Some(10)));
            let filter = binary(
                col("missing", &schema).unwrap(),
                Operator::Gt,
                value,
                &schema,
            );
            let mut request = request(fields);
            request.filters = vec![filter.unwrap()];
            request.limit = Some(1);
            let batches = read(&VortexReader::new(), &store, &object, request).await;
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        });
    }
}
