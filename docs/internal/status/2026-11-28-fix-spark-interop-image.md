**STATUS 2026-11-28: Spark interop image back on 4.1.3, held below 4.2 (`fix/spark-interop-image`).**

The container-image Renovate update (0580cb491) moved `docker-compose.spark.yml` from Spark 4.1 to `apache/spark:4.3.0`, while `spark.jars.packages` stays on `iceberg-spark-runtime-4.1_2.13:1.12.0`, the newest Iceberg runtime. On 4.3.0 every statement fails with an AbstractMethodError on `splitStatements`, so the interop suite was 0 of 31 on main; the container starts and the readiness probe passes, so nothing flagged it. The image is pinned to 4.1.3 and a `renovate.json` rule holds `apache/spark` in that file below 4.2. Evidence: `make test-integration FILTER=spark_interop` on this branch with the committed compose file, 31 of 31 (also 31 of 31 on the DataFusion 56 branch with the same image).

**NEXT:** move the image and the runtime jar together when Iceberg publishes a Spark 4.2+ runtime.
