//! The statistics of one flat file, from its footer.

use beacon_plugin_sdk::datafusion::arrow::datatypes::Schema;
use beacon_plugin_sdk::datafusion::common::Statistics;
use beacon_plugin_sdk::datafusion::common::stats::Precision;
use vortex::dtype::{FieldPath, PType};
use vortex::expr::stats::Stat;
use vortex::file::VortexFile;

/// The statistics of `file` for the columns of `table_schema`.
///
/// The result holds the row count and the null count of each column that the footer
/// has statistics for. The minimum and the maximum stay unknown.
pub(crate) fn file_statistics(file: &VortexFile, table_schema: &Schema) -> Statistics {
    let mut statistics = Statistics::new_unknown(table_schema);
    if let Ok(rows) = usize::try_from(file.row_count()) {
        statistics.num_rows = Precision::Exact(rows);
    }
    let Some(file_stats) = file.file_stats() else {
        return statistics;
    };
    let columns = statistics.column_statistics.iter_mut();
    for (column, field) in columns.zip(table_schema.fields()) {
        let path = FieldPath::from_name(field.name().as_str());
        let Some((aggregates, _)) = file_stats.get_by_path(&path) else {
            continue;
        };
        let nulls = aggregates
            .to_stats_set()
            .get_as::<usize>(Stat::NullCount, &PType::U64.into());
        if let Some(nulls) = nulls.as_exact() {
            column.null_count = Precision::Exact(nulls);
        }
    }
    statistics
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_plugin_sdk::datafusion::arrow::datatypes::{DataType, Field, Schema};
    use beacon_plugin_sdk::datafusion::common::stats::Precision;
    use beacon_plugin_sdk::file_format::FormatReader;

    use crate::flat::VortexReader;
    use crate::testutil::{block_on, memory_store, stations, write_flat};

    #[test]
    fn infer_stats_gives_the_row_count_and_the_null_counts() {
        block_on(async {
            let store = memory_store();
            let object = write_flat(&store, "a.vortex", vec![stations()]).await;
            let table = Arc::new(Schema::new(vec![
                Field::new("depth", DataType::Int32, true),
                Field::new("other", DataType::Utf8, true),
                Field::new("station", DataType::Utf8, true),
            ]));
            let statistics = VortexReader::new()
                .infer_stats(store, &object, table)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(statistics.num_rows, Precision::Exact(3));
            let nulls: Vec<_> = statistics
                .column_statistics
                .iter()
                .map(|column| column.null_count)
                .collect();
            assert_eq!(
                nulls,
                [Precision::Exact(1), Precision::Absent, Precision::Exact(0)]
            );
            // The minimum and the maximum are not available from this plugin.
            assert_eq!(statistics.column_statistics[0].min_value, Precision::Absent);
        });
    }
}
