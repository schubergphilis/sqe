### Changed

- Puffin NDV sidecars store the DataSketches compact theta image

    With `datasketches` 0.7 the theta blob body is the compact image (serial version 3, ordered) that the Puffin spec names for `apache-datasketches-theta-v1`, so other DataSketches readers can parse it and read its estimate. The body no longer needs the `sqe.theta` property. Sidecars written earlier (raw retained hashes, with or without `sqe.theta`) are still read; INSERT, compaction and DELETE carry-forward rewrite them as compact images. Value hashing is unchanged, so SQE sketches do not yet union with sketches from other engines. A binary from before this change reads a compact body as raw hashes, so during a rolling upgrade let only upgraded writers emit statistics.
