//! Test harnesses: invariant checks, property tests, randomized chaos runs,
//! adversarial scenarios and regression tests for fixed bugs.

pub mod adversarial;
pub mod invariants;
pub mod property_tests;
pub mod randomized_chaos;
pub mod regressions;
pub mod scenario;

pub use scenario::{assert_convergence, run_reference_scenario, sync_until_quiescent};
