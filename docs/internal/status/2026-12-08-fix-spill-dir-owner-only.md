**STATUS 2026-12-08: spill directory owner-only, orphaned spill directories swept (`fix/spill-dir-owner-only`, #757).**

`sqe_core::spill_dir::prepare_spill_dir` replaces the coordinator's bare `create_dir_all` and is now also called by the worker (which created nothing before). On unix it sets the root to 0700 and refuses one owned by another user; the owner is learned from an O_EXCL probe file this process creates, so no libc dependency was added. It then creates a per-process `sqe-<pid>-<nonce>` subdirectory (0700) holding an exclusively locked `.lock` file (`File::try_lock`, held in a static for the process lifetime), and DataFusion spills there. Startup sweeps `sqe-*` subdirectories whose lock is free (dead owner); a locked one belongs to a live sibling and is kept. Legacy `datafusion-*` directories in the root go after `SPILL_ORPHAN_TTL` (24 h). No new config key.

Race handling: a sweeper holds the lock it took until the directory is removed, and a process whose new subdirectory is swept before it can lock it retries under a fresh name (up to 5 attempts).

**NEXT:** unchanged.
