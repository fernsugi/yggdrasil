//! `yggd connector`: make, sign and check packages of WASM connectors. No
//! command here needs a server, a config or the network.
//!
//! A publisher runs `keygen` once, then `pack` and `sign` for each version.
//! An organization puts the package file into the packages folder of the
//! server and the signed entry into `config/connectors.yaml` of the tree
//! repository. `verify` checks that both fit.

use clap::Subcommand;
use serde_json::json;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use ygg_connect::package::{self, Manifest};
use ygg_connect::{EnvSecrets, Sandbox, SandboxConfig};
use ygg_core::policy::{ConnectorEntry, Connectors, Tier};
use ygg_core::{Error, Result};

/// How often a new entry polls, in seconds, when the connector can poll.
const POLL_SECONDS: u64 = 300;

/// The commands.
#[derive(Debug, Subcommand)]
pub enum ConnectorCommand {
    /// Make the key pair of a publisher and print the public key.
    Keygen {
        /// The new file for the secret key. Keep it out of Git.
        #[arg(long, value_name = "FILE")]
        out: PathBuf,
    },
    /// Put a manifest into a component. The result is the package file.
    ///
    /// The package is loaded once, to check that it fits the contract.
    Pack {
        /// The WebAssembly component.
        component: PathBuf,
        /// The manifest (JSON).
        #[arg(long, value_name = "FILE")]
        manifest: PathBuf,
        /// The package file. Default: <name>-<version>.wasm in this folder.
        #[arg(long, value_name = "FILE")]
        out: Option<PathBuf>,
    },
    /// Show the manifest and the sha256 of a package.
    Inspect {
        /// The package file.
        package: PathBuf,
    },
    /// Sign a package and print its entry for config/connectors.yaml.
    Sign {
        /// The package file.
        package: PathBuf,
        /// The file with the secret key (from keygen).
        #[arg(long, value_name = "FILE")]
        key: PathBuf,
        /// The trust tier in the entry: official, verified or community.
        #[arg(long, default_value = "community", value_parser = tier)]
        tier: Tier,
    },
    /// Check a packages folder against an allowlist. The exit code is 1 when
    /// an allowed connector would not run.
    Verify {
        /// The allowlist: a copy of config/connectors.yaml.
        #[arg(long, value_name = "FILE")]
        allowlist: PathBuf,
        /// The folder with the package files (*.wasm).
        #[arg(long, value_name = "FOLDER")]
        packages: PathBuf,
    },
}

/// What a command prints on standard output, and how it ends.
#[derive(Debug)]
pub struct Done {
    /// The text.
    pub text: String,
    /// False for a check that found a problem.
    pub good: bool,
}

impl Done {
    fn good(text: String) -> Self {
        Self { text, good: true }
    }

    /// The exit code of the program.
    pub fn code(&self) -> ExitCode {
        if self.good {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        }
    }
}

/// Run one command.
pub async fn run(command: ConnectorCommand) -> Result<Done> {
    match command {
        ConnectorCommand::Keygen { out } => keygen(&out),
        ConnectorCommand::Pack {
            component,
            manifest,
            out,
        } => pack(&component, &manifest, out).await,
        ConnectorCommand::Inspect { package } => inspect(&package),
        ConnectorCommand::Sign { package, key, tier } => sign(&package, &key, tier),
        ConnectorCommand::Verify {
            allowlist,
            packages,
        } => verify(&allowlist, &packages).await,
    }
}

fn tier(text: &str) -> std::result::Result<Tier, String> {
    serde_json::from_value(json!(text)).map_err(|_| "use official, verified or community".into())
}

fn read(what: &str, path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path)
        .map_err(|e| Error::invalid(format!("cannot read {what} {}: {e}", path.display())))
}

fn yaml(value: &impl serde::Serialize) -> Result<String> {
    serde_yaml_ng::to_string(value).map_err(|e| Error::internal(format!("yaml: {e}")))
}

fn sandbox() -> Result<Sandbox> {
    // It only loads packages here. No code of them runs and no secret is read.
    let secrets = Arc::new(EnvSecrets::new("YGG_SECRET_".to_string()));
    Sandbox::new(SandboxConfig::default(), secrets)
}

fn keygen(out: &Path) -> Result<Done> {
    let key = package::generate_key()?;
    let mut new = std::fs::OpenOptions::new();
    // An old file can be a key that is in use.
    new.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        new.mode(0o600);
    }
    new.open(out)
        .and_then(|mut f| writeln!(f, "{}", key.secret))
        .map_err(|e| Error::invalid(format!("cannot write the new file {}: {e}", out.display())))?;
    Ok(Done::good(format!("publisher_key: {}\n", key.public)))
}

async fn pack(component: &Path, manifest: &Path, out: Option<PathBuf>) -> Result<Done> {
    let wasm = read("the component", component)?;
    let manifest: Manifest = serde_json::from_slice(&read("the manifest", manifest)?)
        .map_err(|e| Error::invalid(format!("the manifest {}: {e}", manifest.display())))?;
    let bytes = package::pack(&wasm, &manifest)?;
    let sha256 = package::digest(&bytes);
    sandbox()?.compile(&sha256, &bytes).await?;
    let (name, version) = (&manifest.name, &manifest.version);
    let out = out.unwrap_or_else(|| PathBuf::from(format!("{name}-{version}.wasm")));
    std::fs::write(&out, &bytes)
        .map_err(|e| Error::invalid(format!("cannot write {}: {e}", out.display())))?;
    Ok(Done::good(yaml(&json!({
        "package": out,
        "name": name,
        "version": version,
        "sha256": sha256,
    }))?))
}

fn inspect(path: &Path) -> Result<Done> {
    let bytes = read("the package", path)?;
    let manifest = package::read_manifest(&bytes)?;
    Ok(Done::good(yaml(&json!({
        "sha256": package::digest(&bytes),
        "bytes": bytes.len(),
        "manifest": manifest,
    }))?))
}

fn sign(path: &Path, key: &Path, tier: Tier) -> Result<Done> {
    let bytes = read("the package", path)?;
    let manifest = package::read_manifest(&bytes)?;
    let secret = String::from_utf8(read("the secret key", key)?)
        .map_err(|_| Error::invalid("the secret key must be 64 hex characters"))?;
    let sha256 = package::digest(&bytes);
    let entry = ConnectorEntry {
        name: manifest.name,
        version: manifest.version,
        tier,
        publisher_key: package::public_key(&secret)?,
        signature: package::sign(&secret, &sha256)?,
        sha256,
        hosts: manifest.hosts,
        secrets: manifest.secrets,
        data_types: Some(manifest.data_types),
        languages: vec![],
        poll_seconds: if manifest.poll { POLL_SECONDS } else { 0 },
        config: json!({}),
    };
    let known = match tier {
        Tier::Community => "",
        _ => "# This tier needs the public key in the list `publishers` of the same file.\n",
    };
    let list = Connectors {
        connectors: vec![entry],
        ..Default::default()
    };
    Ok(Done::good(format!(
        "# For config/connectors.yaml of the tree repository.\n\
         # hosts, secrets and data_types are what the connector asks for. It gets only\n\
         # what stays here.\n\
         {known}{}",
        yaml(&list)?
    )))
}

/// The package files of a folder by their sha256.
fn package_files(folder: &Path) -> Result<BTreeMap<String, PathBuf>> {
    let list = std::fs::read_dir(folder)
        .map_err(|e| Error::invalid(format!("cannot read the folder {}: {e}", folder.display())))?;
    let mut files = BTreeMap::new();
    for file in list {
        let path = file?.path();
        if path.extension().is_some_and(|e| e == "wasm") && path.is_file() {
            files.insert(package::digest(&read("the package", &path)?), path);
        }
    }
    Ok(files)
}

async fn verify(allowlist: &Path, packages: &Path) -> Result<Done> {
    let text = String::from_utf8(read("the allowlist", allowlist)?)
        .map_err(|_| Error::invalid("the allowlist is not UTF-8"))?;
    let policy = Connectors::parse(&text)?;
    let list = &policy.connectors;
    let mut files = package_files(packages)?;
    let sandbox = sandbox()?;
    let (mut out, mut good) = (String::new(), true);
    for entry in list {
        let line = match check(entry, &files, &sandbox).await {
            Ok((file, mut warnings)) => {
                match policy.publisher_of(entry) {
                    Some(p) => warnings.insert(0, format!("signed by the publisher {}", p.name)),
                    None => {
                        warnings.insert(0, "nobody in the list `publishers` has its key".into())
                    }
                }
                let warnings: String = warnings.iter().map(|w| format!("\n  note: {w}")).collect();
                format!("ok: {} {}: {file}{warnings}", entry.name, entry.version)
            }
            Err(e) => {
                good = false;
                format!("BAD: {} {}: {e}", entry.name, entry.version)
            }
        };
        let _ = writeln!(out, "{line}");
    }
    files.retain(|sha, _| !list.iter().any(|e| e.sha256.eq_ignore_ascii_case(sha)));
    for (sha, file) in files {
        let _ = writeln!(out, "not in the allowlist: {} ({sha})", file.display());
    }
    Ok(Done { text: out, good })
}

/// The same checks as on the server: hash, signature, manifest, contract.
async fn check(
    entry: &ConnectorEntry,
    files: &BTreeMap<String, PathBuf>,
    sandbox: &Sandbox,
) -> Result<(String, Vec<String>)> {
    let file = files.get(&entry.sha256.to_ascii_lowercase());
    let file = file.ok_or_else(|| {
        Error::not_found(format!(
            "no file in the folder has the sha256 {}",
            entry.sha256
        ))
    })?;
    let bytes = read("the package", file)?;
    let good = package::verify(entry, &bytes)?;
    sandbox.compile(&good.sha256, &bytes).await?;
    Ok((file.display().to_string(), good.warnings))
}
