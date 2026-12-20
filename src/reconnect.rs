//! Compatibility alias module for the reconnection supervisor.
//!
//! The implementation lives in [`crate::supervisor`]; this module re-exports
//! the same policy, event, stats and shared types under names callers often
//! use when talking about reconnecting a plant.

pub use crate::supervisor::*;
