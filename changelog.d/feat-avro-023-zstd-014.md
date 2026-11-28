### Changed

- Iceberg manifests are read and written with apache-avro 0.23 and zstd 0.14

    The vendored iceberg-rust moves from apache-avro 0.22 to 0.23, which builds on zstd 0.14. No zstd 0.13 is left in the dependency graph, so the relabeled `vendor/zstd` copy, its `[patch.crates-io]` entry and its advisory ignores are removed.
