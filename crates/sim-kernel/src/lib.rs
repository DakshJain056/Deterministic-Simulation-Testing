//! Deterministic Discrete-Event Simulation Kernel (clock, network, disk, chaos nemesis).

pub mod kernel;

pub use kernel::{EventQueue, SimEvent};
