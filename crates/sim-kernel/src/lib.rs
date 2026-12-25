//! Deterministic Discrete-Event Simulation Kernel (clock, network, disk, chaos nemesis).

pub mod disk;
pub mod kernel;
pub mod network;

pub use disk::VirtualDisk;
pub use kernel::{EventQueue, SimEvent};
pub use network::{NetworkConfig, VirtualNetwork};
