### Fixed

- A failed scan statistics lookup no longer ranks as an empty scan (#644)

    When a plan held several Iceberg scans, the one chosen for distribution was the largest by estimated size. A statistics error, or a scan with neither row nor byte counts, was mapped to size 0, so an unknown scan tied with a known-empty one and the error vanished. Unknown sizes are now kept apart: a known size, even 0, beats an unknown one, and the error is logged at debug level. Otherwise the same scan is chosen as before.
