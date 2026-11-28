**STATUS 2026-11-28: the security model page documents the write access check (`docs/write-access-check`).**

New section "The write data path: checked before the first file" in `docs/site/book/src/architecture/security-model.md`: the catalog and storage questions, the refusal text and code, the 60 s pass cache, how the outcome depends on vended or static write credentials, and the cost of the storage marker object. Docs only.

**NEXT:** none for the probe: a create-and-abort multipart probe was tried and dropped (the vended write policy has no abort permission, and it was not consistently faster).
