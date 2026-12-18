# beacon-vortex

A plugin for [Beacon](https://github.com/maris-development/beacon) that reads and writes [Vortex](https://github.com/vortex-data/vortex) files.

Beacon marks plugins as beta. The plugin format and the SDK can change in a new Beacon release.

## What the plugin adds

| Format | Reads | Writes | Table function |
| --- | --- | --- | --- |
| `vortex` | Flat Vortex files: one row per record. | Yes | `read_vortex` |
| `vortex_nd` | Vortex files with `beacon.nd` columns: one row per nd batch. | No | `read_vortex_nd` |

Both formats use the file extension `.vortex`. `STORED AS` selects the format by its name.

The `vortex` reader gives the projection, the filters and the limit to the Vortex scan.
The `vortex_nd` reader returns `beacon.nd` structs. Beacon broadcasts them to rows and applies the filters.

## Install the plugin

An admin installs the plugin from a GitHub release:

```sql
INSTALL vortex FROM 'github:<owner>/<repo>@v0.1.0'
```

`BEACON_PLUGINS=vortex=github:<owner>/<repo>@v0.1.0` installs the plugin at server start.
`SELECT * FROM beacon.system.plugins` shows the installed plugins. `UNINSTALL vortex` removes the plugin.

The plugin needs Beacon 2.1 or later, below 3.

## Use the plugin

Read flat files:

```sql
SELECT * FROM read_vortex(['stations.vortex']);
CREATE EXTERNAL TABLE stations STORED AS vortex LOCATION 'stations/';
```

Write a flat file:

```sql
COPY (SELECT * FROM stations) TO 'result.vortex' STORED AS vortex;
```

Read nd files:

```sql
SELECT * FROM read_vortex_nd(['grid.vortex']);
CREATE EXTERNAL TABLE grid STORED AS vortex_nd LOCATION 'grid/';
```

Each reader checks the file. A file of the wrong kind gives an error that names the correct format.

## The nd file layout, version 1

An nd Vortex file is a file where each column is a struct with exactly these fields:

```text
values:    List<T>        the flat values in C order
dim_sizes: List<UInt32>   the size of each axis
dim_names: List<Utf8>     the name of each axis
```

Each row is one nd batch. This is the `beacon.nd` encoding of Beacon.

The reader accepts each list type for the three fields, each integer type for `dim_sizes` and each string type for `dim_names`.

A writer of an nd file sets the footer metadata segment `beacon.nd` to the value `1`. The segment is optional.

| File | Kind |
| --- | --- |
| No columns | flat |
| No column has the nd shape, no `beacon.nd` segment | flat |
| Each column has the nd shape, segment `1` or no segment | nd |
| Some columns have the nd shape, but not all | invalid |
| A `beacon.nd` segment, but not each column has the nd shape | invalid |
| A `beacon.nd` segment with a value that is not `1` | invalid |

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

- `COPY TO` does not write nd files. Beacon gives a plugin writer flat rows only.
- Arrow metadata survives only in files that this plugin writes. A file from a different tool has no schema copy, so its geometry columns are plain columns.
- A file where each column has the nd shape is always an nd file.
- One file is one scan partition.
- File statistics hold the row count and the null counts. They hold no minimum and no maximum.
- The plugin starts worker threads of its own for the Vortex scans: the number of CPU cores minus one.

## Build and test

```bash
cargo test --manifest-path native/Cargo.toml
cargo build --release --manifest-path native/Cargo.toml
```

The tests run without a Tokio runtime, because Beacon gives a file format plugin none.

To make an nd sample file for a manual check in a Beacon server:

```bash
VORTEX_ND_SAMPLE_DIR=/some/directory cargo test --manifest-path native/Cargo.toml -- --ignored
```

The file `sample_nd.vortex` holds two nd batches. `SELECT count(*) FROM read_vortex_nd(['sample_nd.vortex'])` must return 12.

## Release

Set `plugin.version` in `beacon-plugin.toml`, commit and push a tag `v<version>`.
The release workflow builds the archives for Linux, macOS and Windows.

The plugin uses `vortex` and `vortex-datafusion` 0.92.0. That release uses the same DataFusion, Arrow and `object_store` versions as Beacon 2.1.
Build the plugin with the SDK tag of the Beacon version that runs it.

## License

Apache-2.0. See [LICENSE](LICENSE).
