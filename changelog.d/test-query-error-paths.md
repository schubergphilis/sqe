### Fixed

- A user's mistake in a query or write is now reported as a client error, not as an engine failure

    Before, these mistakes were reported as `ExecutionFailed`, `CatalogError` or an empty success, which Flight SQL clients see as gRPC `Internal`. Each now returns a specific client error:
    - an unknown snapshot, ref or timestamp in time travel;
    - DROP, ALTER or INSERT on a missing table, and DROP SCHEMA of a missing schema;
    - an unknown catalog in a three-part name;
    - an INSERT with the wrong number of columns or a value that cannot be cast;
    - ALTER DROP COLUMN of a missing column;
    - an unknown column in a DELETE predicate;
    - division by zero.

    `DESCRIBE` and `SHOW COLUMNS` of a missing table now fail with TableNotFound instead of returning an empty result.

    `UPDATE` and `MERGE ... UPDATE SET` of a column that does not exist are refused. Before, an UPDATE reported one row changed and wrote nothing.

    Client messages no longer show:
    - the catalog's debug form of a name (`TableIdent { namespace: ... }`); they show `schema.table`;
    - the engine's internal `__pol_*` / `__sqe_*` columns in the "Valid fields are" list.

    DataFusion errors wrapped in `Context`, `Diagnostic` or `Shared` keep the code of the error they wrap. An error raised while results stream (Flight SQL DoGet) keeps its own code. Before, every streaming error became `ExecutionFailed`, so a division by zero reached the client as gRPC `Internal`.
