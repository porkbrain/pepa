//! The real simulation thread running the [`Counter`](pepa_example_counter::Counter)
//! service, on a store epoch 1 owns and a wall clock the test moves.

mod changes;
mod commands;
mod counter_service;
mod following;
mod harness;
mod inbox;
mod projections;
mod restores;
mod snapshots;
