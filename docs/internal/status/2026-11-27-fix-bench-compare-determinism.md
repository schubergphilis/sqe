**STATUS 2026-11-27: SF1 Trino value diffs fixed at the source (`fix/bench-compare-determinism`).**

The SF1 compare against Trino reported value diffs where both engines were
correct. Causes and fixes:

- TPC-C `customer_balance`, `payment` and TPC-E `trade_result` cut ties at
  `LIMIT`. Their ORDER BY now covers every projected column the sort key does
  not determine. The TPC-C generator is spec-correct (every customer starts at
  -10.00) and stays unchanged.
- ClickBench data was uniform, so rank 10 tied with rank 11 in the ranked
  queries. `generate/clickbench.rs` now plants twelve heavy hitters per ranked
  dimension (UserID, RegionID, CounterID, mobile phone/model/OS, Age/Sex,
  UserAgent, and the q22 Google phrases) with sizes 168..36 per 10,000 rows.
  `ranked_queries_have_one_answer_at_sf1` checks the cut-off for every ranked
  query. CounterID 62 is now ~1.7% of rows (was 1%). The generation golden for
  `clickbench.hits` was re-recorded; no other table changed.
- ClickBench q17 has no ORDER BY; it is compared on row count only
  (`-- compare: row-count`, read by `values_are_comparable`).
- bank q05: Trino rounds `timestamp(6)` to milliseconds unless the client sends
  `X-Trino-Client-Capabilities: PARAMETRIC_DATETIME`. The sqe-bench Trino client
  now does.
- q27/q28: `HAVING COUNT(*) > 100000` cannot hold at SF1 (100k rows). The
  expected-rows manifest records both as empty at SF1, and q27 at SF10.

ClickBench timings from before this change are not comparable with later ones.

**NEXT:** apply the same fixes on the DataFusion 56 branch and rerun the SF1
compare there; any value diff left only on DF56 is a regression.
