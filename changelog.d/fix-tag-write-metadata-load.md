### Fixed

- Column tags: on a catalog with engine credentials, `ALTER TABLE ... SET/UNSET TAGS` by a person holding the tag privilege but no data grant is no longer refused by the catalog before the tag check runs (#946)

    The tag write loaded the table through the write client, which asks the catalog for vended data credentials. It now loads the table's metadata only, as the person and without read delegation, then commits the tag properties as before.
