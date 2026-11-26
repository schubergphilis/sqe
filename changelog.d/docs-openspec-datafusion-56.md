### Changed

- Docs: plan for the DataFusion 56 upgrade

    An OpenSpec change (`datafusion-56-upgrade`) lays out the move to DataFusion 56, arrow 60.1, object_store 0.14 and sqlparser 0.63, the vendor patches it lets us drop, a vendored datafusion-functions-json backport until upstream releases for DataFusion 56, and the semantics held per protocol: after the upgrade, `element_at` on a missing map key returns an empty list over Flight SQL and NULL over the Trino endpoint. No code changes yet.
