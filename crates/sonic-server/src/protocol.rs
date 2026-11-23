//! SonicWire frame format and wire messages.
//!
//! The format lives in the `sonic-wire` crate so a client can speak it without
//! depending on the server. This module re-exports it, so the server's own use
//! of `crate::protocol::Request` is unchanged.

pub use sonic_wire::*;
