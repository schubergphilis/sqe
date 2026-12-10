### Changed

- A query that ends in "table not found" now logs the catalog's own answer at info (catalog, warehouse, namespace, table, error), and a `USE`d catalog that discovery does not register logs which configured default the session falls back to
