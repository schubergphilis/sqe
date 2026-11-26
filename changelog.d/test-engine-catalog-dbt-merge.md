### Changed

- Tests: a dbt-shaped MERGE, an UPDATE and a DELETE on a configured engine-credential catalog run through the write handler end to end (#934)

    Each loads its target with the person's keys, reaches the catalog's write check as the person and fetches no engine keys. The test guards the write-target fix of 0.59.1 against a return of the refusal "the table was loaded with the engine's read keys".
