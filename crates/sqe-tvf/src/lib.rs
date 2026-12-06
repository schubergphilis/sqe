//! File table functions (`read_csv`, `read_json`, `read_parquet`).
//!
//! Split out of `sqe-catalog` so the catalog crate's compile chain does not
//! carry the file readers. Everything here builds on `sqe_catalog`'s shared
//! helpers (`file_tvf_common`, `file_tvf_prepare`, `scoped_table`).

pub mod read_csv;
pub mod read_json;
mod read_json_buffer;
pub mod read_parquet;
