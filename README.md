# beacon-vortex

A plugin for [Beacon](https://github.com/maris-development/beacon) that reads and writes [Vortex](https://github.com/vortex-data/vortex) files.

## What the plugin adds

| Format | Reads | Writes | Table function |
| --- | --- | --- | --- |
| `vortex` | Vortex files | Yes | `read_vortex` |

The format uses the file extension `.vortex`.
The reader gives the projection, the filters and the limit to the Vortex scan.

## Install the plugin

Download version 0.1.0:

```sql
INSTALL vortex FROM 'github:maris-development/beacon-vortex@v0.1.0'
```

## Use the plugin

Read files:

```sql
SELECT * FROM read_vortex(['stations.vortex']);
CREATE EXTERNAL TABLE stations STORED AS vortex LOCATION 'stations/';
```

Write a file:

```sql
COPY (SELECT * FROM stations) TO 'result.vortex' STORED AS vortex;
```

## Arrow metadata

A Vortex file does not keep Arrow field metadata or schema metadata.
So the `vortex` writer stores a copy of the Arrow schema in the footer metadata segment `beacon.arrow_schema`.
The `vortex` reader puts the metadata back on each column with the same name and type.
This keeps extension marks, for example GeoArrow.

Vortex has native GeoArrow types in the crate `vortex-spatial`. The plugin does not use them yet.
`vortex-spatial` 0.92 needs Arrow 58, and Beacon 2.1 uses Arrow 59.
The releases from 0.94 need DataFusion 56, so they can replace the schema copy for geometry columns when Beacon uses DataFusion 56.
Until then, a file with `vortex.st.*` columns from a different tool can fail to open.

## Limits

Each point is work that is not done yet:

- [ ] Keep geometry types in files from other tools. This needs `vortex-spatial`, and thus Beacon on DataFusion 56.
- [ ] Split one file across scan partitions. Now one file is one scan partition.
- [ ] Give the minimum and the maximum in the file statistics. Now they hold the row count and the null counts.
- [ ] Use the runtime of Beacon for the Vortex scans. Now the plugin starts worker threads of its own: the number of CPU cores minus one.

## Build and test

```bash
cargo test --manifest-path native/Cargo.toml
cargo build --release --manifest-path native/Cargo.toml
```

The tests run without a Tokio runtime, because Beacon gives a file format plugin none.

## Release

Set `plugin.version` in `beacon-plugin.toml`, commit and push a tag `v<version>`.
The release workflow builds the archives for Linux, macOS and Windows.

The plugin uses `vortex` and `vortex-datafusion` 0.92.0. That release uses the same DataFusion, Arrow and `object_store` versions as Beacon 2.1.
Build the plugin with the SDK tag of the Beacon version that runs it.

## License

Apache-2.0. See [LICENSE](LICENSE).
