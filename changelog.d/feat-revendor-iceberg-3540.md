### Fixed

- A filter on a column whose type was widened (`int` to `long`, `float` to `double`, a wider decimal) keeps every matching row in files written before the change

    The vendored iceberg-rust is refreshed to apache `main` at `90e454aa5`, which converts the filtered columns to the table's types before evaluating the filter. Before, a literal out of range for the old type became NULL and dropped every row. The refresh also takes upstream's lazy delete-file sizes, per-spec manifest grouping on append, and V2 manifests that leave out V3-only fields. SQE's vendor patches are carried over; OpenDAL stays at 0.58 until the metrics layer is ported to 0.59.
