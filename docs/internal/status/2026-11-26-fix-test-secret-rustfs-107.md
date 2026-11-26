**STATUS 2026-11-26: test stack on RustFS 1.0.7 with an 8+ byte secret (`fix/test-secret-rustfs-107`).**

RustFS 1.0.7 refuses a secret key under 8 bytes, so the test stack was held
on 1.0.4. The test secret is now `s3adminpw`, the value the quickstarts
already used, in `docker-compose.test.yml`, the Spark and Nessie overlays,
the bootstrap and benchmark scripts, the `tests/` configs, the Trino catalog
properties and the integration tests. `docker-compose.test.yml` and the
hive-external-s3 quickstart pin `rustfs/rustfs:1.0.7` by version, never
`latest`. The access key stays `s3admin`.

The other quickstarts and `tests/matrix` keep their own older RustFS pins;
their secrets were already 8+ bytes. A stack already running keeps
the old image and key until it is recreated (`down -v` once).

**NEXT:** move the remaining quickstart RustFS pins (1.0.0-alpha.89,
1.0.0-rc.6) to a released version, one stack at a time with its own run.
