//! Deterministic Discrete-Event Simulation Kernel (clock, network, disk, chaos nemesis).

pub mod chaos;
pub mod client;
pub mod disk;
pub mod kernel;
pub mod network;
pub mod runner;

pub use chaos::{
    generate_fault_schedule, is_fault_enabled, ChaosAction, ChaosProfile, ScheduledFault,
    BLACKHOLE_DURATION_NS, HEAL_WINDOW_NS,
};
pub use client::{
    format_cmd_summary, format_result_summary, ClientAction, ClientOpEvent, ClientWorkload,
    DEFAULT_KEYS,
};
pub use disk::VirtualDisk;
pub use kernel::{EventQueue, SimEvent};
pub use network::{NetworkConfig, VirtualNetwork};
pub use runner::{
    run_simulation, run_simulation_with_observer, SimConfig, SimObserver, SimOutcome,
};
