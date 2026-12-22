//! Yggdrasil connector: merged pull requests of a GitHub repository.
//!
//! [`pulls`] has all the logic and no host calls, so its tests run on any
//! machine. The `guest` module only joins it to the WebAssembly contract.

pub mod pulls;

#[cfg(any(target_arch = "wasm32", feature = "check-guest"))]
mod guest;
