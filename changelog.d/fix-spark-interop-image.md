### Fixed

- Tests: the Spark interop stack runs Spark 4.1.3 again

    A container-image update moved `docker-compose.spark.yml` to Spark 4.3.0, which cannot load the Iceberg Spark 4.1 runtime, so every interop statement failed. The image is back on 4.1.3, and Renovate holds it below 4.2 until Iceberg ships a newer Spark runtime.
