### Fixed

- The workspace-hack crate is back in sync after the rust minor/patch update

    The update moved `geo-types` to its `rstar_0_14` feature without regenerating the workspace-hack crate, so `cargo hakari generate --diff` failed on main. Regenerating it also drops the duplicate `rstar 0.12` and `heapless` from the lockfile.
