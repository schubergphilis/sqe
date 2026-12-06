### Changed

- The file table functions `read_parquet`, `read_csv` and `read_json` move from `sqe-catalog` into a new `sqe-tvf` crate

    A pure move: same SQL surface, path policy and caller checks. `sqe-catalog` keeps the shared planning entry point and the file-function helpers. The catalog crate's own compile time drops by about a third (rustc 55 s to 38 s; the new crate takes 1 s), and an edit to a file reader no longer rebuilds `sqe-write` or `sqe-worker`.
