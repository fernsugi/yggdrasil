//! Git forges: the hosts of the tree repository.
//!
//! * [`LocalForge`]: a bare Git repository in a folder. For tests and dev mode.
//! * `GiteaForge`, `GitHubForge`: real forges over their HTTP APIs.

pub mod local;
#[doc(hidden)]
pub mod testkit;

pub use local::LocalForge;
