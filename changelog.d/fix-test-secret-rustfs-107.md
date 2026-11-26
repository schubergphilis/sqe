### Changed

- Tests: the integration stack and the hive-external-s3 quickstart run RustFS 1.0.7, pinned by version

    The test S3 secret key is now `s3adminpw` (9 bytes) instead of `s3admin` (7 bytes), the value the other quickstarts already use, because RustFS 1.0.7 refuses a secret key shorter than 8 bytes. The compose files, bootstrap and benchmark scripts, test configs and integration tests move together. The access key stays `s3admin`. A test stack already running keeps the old image and key until it is recreated: run `docker compose -f docker-compose.test.yml down -v` once.
