### Changed

- Vendored iceberg-rust rebased on apache main `b879b9626`

    `vendor/iceberg-rust` now merges apache main at `b879b9626` (the last commit on Arrow 59) into the previous tree. Two open apache pull requests are applied at a pinned tip: the merging snapshot producer and manifest filter (#3564), and the retry on 401 / 419 (#3769), which replaces SQE's own refresh-after-401 patch. The SQE patch families are re-ported on top. Every earlier apache backport is now part of the base. Iceberg `binary` reads as Arrow `Binary` instead of `LargeBinary` (apache #2710). A geometry column without a CRS (`srid:0`) now reads as SRID 0 instead of 4326, since the Arrow export leaves its CRS out and tags the `OGC:CRS84` default explicitly. SQE turns off the REST client's new table cache (`rest-table-cache.max-entries=0`), because its own per-user metadata cache already revalidates with ETag and is invalidated on every write. The vendor README lists every layer, patch and dropped item.
