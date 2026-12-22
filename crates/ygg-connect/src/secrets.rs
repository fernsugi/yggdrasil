//! Where secret values for connectors come from. A connector gets only the
//! secrets that its allowlist entry grants. Values never go to a log or an
//! error text.

use async_trait::async_trait;
use std::path::PathBuf;
use ygg_core::Result;

use crate::package::check_secret_name;

/// A place that holds secret values by name.
#[async_trait]
pub trait SecretSource: Send + Sync {
    /// The value of a secret, or `None` when the source does not have it.
    async fn get(&self, name: &str) -> Result<Option<String>>;
}

/// The default prefix of [`EnvSecrets`].
pub const DEFAULT_ENV_PREFIX: &str = "YGG_SECRET_";

/// Secrets from environment variables: the variable is the prefix and then
/// the name, with `-` and `.` turned into `_`. With the default prefix the
/// secret `GITHUB_TOKEN` is read from `YGG_SECRET_GITHUB_TOKEN`.
#[derive(Clone, Debug)]
pub struct EnvSecrets {
    prefix: String,
}

impl Default for EnvSecrets {
    fn default() -> Self {
        Self::new(DEFAULT_ENV_PREFIX)
    }
}

impl EnvSecrets {
    /// Read variables that start with `prefix`.
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
        }
    }

    /// The variable name for a secret.
    pub fn variable(&self, name: &str) -> String {
        let tail: String = name
            .chars()
            .map(|c| if c == '-' || c == '.' { '_' } else { c })
            .collect();
        format!("{}{tail}", self.prefix)
    }
}

#[async_trait]
impl SecretSource for EnvSecrets {
    async fn get(&self, name: &str) -> Result<Option<String>> {
        check_secret_name(name)?;
        Ok(std::env::var(self.variable(name))
            .ok()
            .filter(|v| !v.is_empty()))
    }
}

/// Secrets from a folder with one file per secret (the file name is the
/// secret name). This suits a vault agent or container secrets. A trailing
/// line break is removed.
#[derive(Clone, Debug)]
pub struct DirSecrets {
    dir: PathBuf,
}

impl DirSecrets {
    /// Read files in `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }
}

/// Largest accepted secret file, in bytes.
const MAX_SECRET_BYTES: u64 = 64 * 1024;

#[async_trait]
impl SecretSource for DirSecrets {
    async fn get(&self, name: &str) -> Result<Option<String>> {
        // The name check keeps the path inside the folder: no `/`, no `..`.
        check_secret_name(name)?;
        let path = self.dir.join(name);
        let meta = match tokio::fs::metadata(&path).await {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => {
                return Err(ygg_core::Error::external(format!(
                    "secret {name}: {}",
                    e.kind()
                )));
            }
        };
        if !meta.is_file() || meta.len() > MAX_SECRET_BYTES {
            return Err(ygg_core::Error::invalid(format!(
                "secret {name}: not a file or larger than {MAX_SECRET_BYTES} bytes"
            )));
        }
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| ygg_core::Error::external(format!("secret {name}: {}", e.kind())))?;
        let text = String::from_utf8(bytes)
            .map_err(|_| ygg_core::Error::invalid(format!("secret {name}: not UTF-8 text")))?;
        let value = text.strip_suffix('\n').unwrap_or(&text);
        let value = value.strip_suffix('\r').unwrap_or(value);
        Ok(Some(value.to_string()).filter(|v| !v.is_empty()))
    }
}

/// Try several sources in order; the first one that has the secret wins.
pub struct ChainSecrets(pub Vec<std::sync::Arc<dyn SecretSource>>);

#[async_trait]
impl SecretSource for ChainSecrets {
    async fn get(&self, name: &str) -> Result<Option<String>> {
        for s in &self.0 {
            if let Some(v) = s.get(name).await? {
                return Ok(Some(v));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn environment_variables() {
        let s = EnvSecrets::default();
        assert_eq!(s.variable("api-key.v2"), "YGG_SECRET_api_key_v2");
        assert_eq!(s.get("SURELY_NOT_SET_9F3A").await.unwrap(), None);
        // The empty prefix reads a variable that every test process has.
        let path = EnvSecrets::new("").get("PATH").await.unwrap();
        assert_eq!(path, std::env::var("PATH").ok());
        assert!(s.get("../etc").await.is_err());
    }

    #[tokio::test]
    async fn a_folder_with_one_file_per_secret() {
        let dir = tempfile::tempdir().unwrap();
        let value = ["tok", "en-", "123"].concat();
        std::fs::write(dir.path().join("API_TOKEN"), format!("{value}\n")).unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        let s = DirSecrets::new(dir.path());
        assert_eq!(s.get("API_TOKEN").await.unwrap(), Some(value.clone()));
        assert_eq!(s.get("MISSING").await.unwrap(), None);
        assert!(s.get("sub").await.is_err(), "a folder is not a secret");
        assert!(
            s.get("../API_TOKEN").await.is_err(),
            "no way out of the folder"
        );

        let chain = ChainSecrets(vec![
            std::sync::Arc::new(EnvSecrets::default()),
            std::sync::Arc::new(s),
        ]);
        assert_eq!(chain.get("API_TOKEN").await.unwrap(), Some(value));
    }
}
