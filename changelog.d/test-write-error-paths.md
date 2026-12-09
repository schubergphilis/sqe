### Fixed

- A COMMIT sent again after a catalog error whose outcome was unknown no longer reports the transaction as rolled back when the first attempt landed

    When the catalog answered the publish with a 5xx after applying it, the data was on `main` and the transaction branch was gone. The next COMMIT found the branch missing, reported `TransactionConflict` ("rolled back") and tried to drop the branches, so a client could re-run writes that had already been committed. COMMIT now remembers the head each attempt sent; when the branch is gone and `main` descends from that head, it reports the transaction committed.

### Testing

- Failure-path tests for the write commit paths: transaction publish (unknown commit state, 409 once and on every attempt, failed load, catalog without multi-table commit, failed branch creation), the commit retry helpers, CTAS rollback, MERGE cardinality refusal, `DROP SCHEMA` without and with `CASCADE`, and partition-transform parse errors. A fault-injecting catalog wrapper drives them under `test-sqlite`.
