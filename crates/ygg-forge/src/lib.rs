//! Git forges: the hosts of the tree repository.
//!
//! * [`LocalForge`]: a bare Git repository in a folder. For tests and dev mode.
//! * [`GiteaForge`]: Gitea and Forgejo over their HTTP API.
//! * [`GitHubForge`]: GitHub and GitHub Enterprise Server over the REST API.

pub mod gitea;
pub mod github;
pub mod local;
mod remote;
#[doc(hidden)]
pub mod testkit;

pub use gitea::{GiteaConfig, GiteaForge};
pub use github::{GitHubConfig, GitHubForge};
pub use local::LocalForge;
