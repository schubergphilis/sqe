# fix/test-stack-rustfs-pin

**Date:** 2026-11-26

`docker-compose.test.yml` and `quickstart/hive-external-s3` used
`rustfs/rustfs:latest`. `latest` moved from 1.0.4 to 1.0.7 on 26 Nov 2026, and
1.0.7 exits at startup with "RUSTFS_SECRET_KEY must be at least 8 bytes". The
test credentials are `s3admin` (7 bytes), so `make test-integration` stopped at
"Waiting for RustFS... TIMEOUT". Both now pin `rustfs/rustfs:1.0.4`, the last
image the suites ran on. The other stacks already pin a version.

Gate: `make test-integration FILTER=catalog_discovery_test` on its own compose
project; result in the MR.

**NEXT:** before moving to RustFS 1.0.7 or later, change the test secret to 8
bytes or more in the compose files, the bootstrap scripts and the suites that
hard-code `s3admin`, in one MR.
