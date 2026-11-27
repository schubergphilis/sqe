-- name: ClickBench Q17 — Top user + search phrase combos (unordered)
-- timeout: 30s
-- compare: row-count
-- LIMIT without ORDER BY: any 10 groups are a correct answer, so the
-- Trino comparison checks the row count only.
SELECT "UserID", "SearchPhrase", COUNT(*)
FROM hits
GROUP BY "UserID", "SearchPhrase"
LIMIT 10;
