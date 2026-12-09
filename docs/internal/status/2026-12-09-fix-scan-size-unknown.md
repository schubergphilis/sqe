**STATUS 2026-12-09: scan statistics failure is "unknown", not zero (`fix/scan-size-unknown`, #644).**

`find_iceberg_scan` in `query_handler.rs` picks the largest Iceberg scan of a plan to distribute. It mapped a statistics error, and "no rows and no bytes known", to size 0, so an unknown scan tied with a known-empty one and the error was dropped. The size is now `Option<u64>`; the choice lives in the pure `largest_by_known_size`: a known size (including 0) beats an unknown one, equal sizes keep the last item, as `max_by_key` did, including an all-unknown set, so no plan changes except where a known size now beats an unknown one. The statistics error is logged at `debug!`.

Limits: the traversal order still decides among all-unknown scans.

**NEXT:** unchanged.
