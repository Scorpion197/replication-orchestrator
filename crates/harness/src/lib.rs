//! M7 harness: a seeded source workload with its expected logical state, a
//! destination verifier, timing on one monotonic clock, an invariant
//! observer and evidence records. Nothing here talks to a database; the
//! scenario tests supply the I/O.

pub mod evidence;
pub mod invariants;
pub mod rng;
pub mod runner;
pub mod stats;
pub mod timing;
pub mod verify;
pub mod workload;

#[cfg(test)]
mod tests;
