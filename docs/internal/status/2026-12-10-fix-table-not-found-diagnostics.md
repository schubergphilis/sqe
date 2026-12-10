**STATUS 2026-12-10: log the catalog's reason behind "table not found" (`fix/table-not-found-diagnostics`).**

A portal live run (IC-7) had a service principal get "table not found" on a discovered warehouse it had just `USE`d, with nothing in the SQE log to say why. SQE answers "table not found" only when the catalog returned TableNotFound (loadTable, or the authorization HEAD on a cached table) and no view matched; that answer was logged at debug. It is now logged at info. A `USE`d catalog that discovery does not register now logs the fallback default; the refusal reason was already logged by `discover_catalog_provider`. Logging only, no behaviour change. The suspected cause of the run (a fresh principal whose group membership had not reached Polaris/Ranger yet) is not confirmed.

**NEXT:** unchanged
