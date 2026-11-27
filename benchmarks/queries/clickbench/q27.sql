-- name: ClickBench Q27 — Counters with long average URLs (HAVING filter)
-- timeout: 30s
-- Result is empty below about sf60 by design. The `> 100000` threshold is the
-- canonical ClickBench query text, calibrated for the real ~100M-row dataset.
-- Our generator's busiest CounterID holds ~1.7% of rows, so it only crosses
-- 100k at about 6M rows (sf60). The expected-rows manifest records the empty
-- result at sf1 and sf10.
SELECT "CounterID", AVG(LENGTH("URL")) AS l, COUNT(*) AS c
FROM hits
WHERE "URL" <> ''
GROUP BY "CounterID"
HAVING COUNT(*) > 100000
ORDER BY l DESC
LIMIT 25;
