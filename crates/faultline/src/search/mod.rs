//! Smarter ways to look for failures than uniform random seeds: swarm profiles and PCT-style
//! stalls (in `scenario`), a coverage signal, a scenario mutator and a coverage-guided fuzzer.

pub mod coverage;
pub mod fuzz;
pub mod mutate;
