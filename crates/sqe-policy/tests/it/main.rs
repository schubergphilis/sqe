//! One integration-test binary for sqe-policy (was one per file, each linking
//! DataFusion). Add new tests as a module here, not as `tests/*.rs`.

mod default_scope_policy;
mod guard_ab;
mod identifier_case_policy;
mod polaris_grants_failures;
mod policy_fingerprint;
mod ranger_grants_failures;
mod ranger_grants_wiremock;
mod ranger_privilege_bundles;
mod ranger_store_failures;
mod ranger_store_wiremock;
mod rewriter_integration;
mod rewriter_shapes;
mod tag_projector_failures;
mod view_bypass_policy;
