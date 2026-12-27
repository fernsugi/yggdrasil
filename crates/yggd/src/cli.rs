//! The command line.

use crate::ask;
use crate::config::{Config, DEFAULT_LISTEN, LogConfig, Mode, process_env};
use crate::connector::{self, ConnectorCommand};
use crate::run::{self, Job, WhenEmpty};
use clap::{Parser, Subcommand, ValueEnum};
use std::io::Read;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;
use ygg_core::{Error, Result};
use ygg_engine::default_seed;

/// Yggdrasil: organizational memory as reviewed decision cards in a Git tree.
#[derive(Debug, Parser)]
#[command(name = "yggd", version, about)]
pub struct Cli {
    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// The commands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run everything locally with zero setup (one open identity, loopback only).
    Dev {
        /// Folder for the local files.
        #[arg(long, default_value = ".ygg")]
        data_dir: PathBuf,
        /// Address and port of the gateway. Must be a loopback address.
        #[arg(long, default_value = DEFAULT_LISTEN)]
        listen: String,
        /// The identity of every request.
        #[arg(long = "as", value_name = "ID", default_value = "dev")]
        actor: String,
        /// Name of the organization, for a new tree.
        #[arg(long, default_value = "Dev")]
        organization: String,
    },
    /// Make the first commit of the tree repository.
    Init {
        /// The deployment config.
        #[arg(long)]
        config: PathBuf,
        /// Name of the organization.
        #[arg(long)]
        organization: String,
        /// A YAML list of the fixed top-level nodes. Default: the built-in seed.
        #[arg(long)]
        seed: Option<PathBuf>,
        /// A folder with policy files (levels.yaml, filters.yaml,
        /// settings.yaml, connectors.yaml) that replace the built-in defaults.
        #[arg(long)]
        policy_dir: Option<PathBuf>,
    },
    /// Run the HTTP gateway and the workers.
    Serve {
        /// The deployment config.
        #[arg(long)]
        config: PathBuf,
    },
    /// Serve MCP over standard input and output as one identity (dev mode only).
    Stdio {
        /// The deployment config. Without it, the local setup of `yggd dev` is used.
        #[arg(long, conflicts_with = "data_dir")]
        config: Option<PathBuf>,
        /// Folder for the local files, when there is no config.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// The identity of every call.
        #[arg(long = "as", value_name = "ID")]
        actor: String,
    },
    /// Run one pass of a worker and print its report as JSON.
    Job {
        /// Which pass.
        which: JobArg,
        /// Only for sync: also take a store that belongs to another tree, for
        /// example after you restored an old backup of the repository. The
        /// cards that are not in this repository leave the store.
        #[arg(long)]
        take_over: bool,
        /// The deployment config.
        #[arg(long)]
        config: PathBuf,
    },
    /// Make, sign and check packages of WASM connectors.
    #[command(subcommand)]
    Connector(ConnectorCommand),
    /// Ask the configured decision model labelled cases and write its answers.
    ///
    /// The texts of the cases go to the model of the slot. One JSON line for
    /// each case comes back, for `python -m eval run --replies` in the folder
    /// ml. The exit code is 1 when a case has no answer.
    Ask {
        /// The deployment config.
        #[arg(long)]
        config: PathBuf,
        /// Which model slot.
        #[arg(long)]
        slot: ask::Slot,
        /// The cases, one JSON object in each line.
        #[arg(long, value_name = "FILE")]
        cases: PathBuf,
        /// Write the answers to this file. Default: standard output.
        #[arg(long, value_name = "FILE")]
        out: Option<PathBuf>,
        /// How many cases to ask at the same time. More than 1 is faster, but
        /// the measured times then include the load.
        #[arg(long, value_name = "N", default_value = "1")]
        parallel: NonZeroUsize,
    },
    /// Read a token on standard input and print its SHA-256 for auth.tokens.
    TokenHash,
    /// Check a config and print a summary (never a secret value).
    Check {
        /// The deployment config.
        #[arg(long)]
        config: PathBuf,
    },
}

/// The passes of `yggd job`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum JobArg {
    /// One pipeline pass.
    Pipeline,
    /// One merge bot pass.
    Review,
    /// One upkeep run.
    Upkeep,
    /// One red-team run.
    Redteam,
    /// Bring the store in line with the main branch.
    Sync,
    /// One look at the sources: poll the connectors and MCP servers, read the
    /// drop folders.
    Connect,
    /// Change to the embedding model of the config: every card gets a new search
    /// vector. Stop all other yggd processes first. A second run goes on where
    /// this one stopped.
    Reembed,
}

impl JobArg {
    fn job(self, take_over: bool) -> Result<Job> {
        if take_over && self != Self::Sync {
            return Err(Error::invalid("--take-over works only with yggd job sync"));
        }
        Ok(match self {
            JobArg::Pipeline => Job::Pipeline,
            JobArg::Review => Job::Review,
            JobArg::Upkeep => Job::Upkeep,
            JobArg::Redteam => Job::Redteam,
            JobArg::Sync => Job::Sync { take_over },
            JobArg::Connect => Job::Connect,
            JobArg::Reembed => Job::Reembed,
        })
    }
}

/// Run a parsed command line. Errors go to standard error, with exit code 1.
pub fn run(cli: Cli) -> ExitCode {
    match execute(cli) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("yggd: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Run a future to its end on a new runtime.
fn block_on<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| Error::internal(format!("cannot start the async runtime: {e}")))?;
    let out = runtime.block_on(work);
    // Everything that must end has ended. What is left can wait for ever: a
    // read of standard input cannot be cancelled. Do not wait for it.
    runtime.shutdown_timeout(Duration::from_millis(200));
    out
}

fn load(path: &Path) -> Result<Config> {
    let cfg = Config::load(path)?;
    run::init_logging(&cfg.log);
    Ok(cfg)
}

fn execute(cli: Cli) -> Result<ExitCode> {
    ygg_http::install_crypto();
    let env = &process_env;
    match cli.command {
        Command::Connector(command) => {
            let done = block_on(connector::run(command))?;
            print!("{}", done.text);
            return Ok(done.code());
        }
        Command::Ask {
            config,
            slot,
            cases,
            out,
            parallel,
        } => {
            let cfg = load(&config)?;
            return ask_cases(&cfg, slot, &cases, out.as_deref(), parallel.get());
        }
        Command::TokenHash => {
            let mut input = String::new();
            std::io::stdin()
                .read_to_string(&mut input)
                .map_err(|e| Error::invalid(format!("cannot read standard input: {e}")))?;
            println!("{}", token_hash_of(&input)?);
        }
        Command::Check { config } => {
            let cfg = Config::load(&config)?;
            println!("{}", run::check(&cfg, env)?);
        }
        Command::Dev {
            data_dir,
            listen,
            actor,
            organization,
        } => {
            run::init_logging(&LogConfig::default());
            let cfg = Config::dev(data_dir, listen, &actor);
            block_on(run::serve(
                &cfg,
                Mode::Dev,
                env,
                &WhenEmpty::Initialize { organization },
            ))?;
        }
        Command::Serve { config } => {
            let cfg = load(&config)?;
            block_on(run::serve(&cfg, Mode::Serve, env, &WhenEmpty::Refuse))?;
        }
        Command::Stdio {
            config,
            data_dir,
            actor,
        } => {
            let (cfg, when_empty) = match config {
                Some(path) => (load(&path)?, WhenEmpty::Refuse),
                None => {
                    run::init_logging(&LogConfig::default());
                    let dir = data_dir.unwrap_or_else(|| PathBuf::from(".ygg"));
                    (
                        Config::dev(dir, DEFAULT_LISTEN, &actor),
                        WhenEmpty::Initialize {
                            organization: "Dev".into(),
                        },
                    )
                }
            };
            block_on(run::stdio(&cfg, &actor, env, &when_empty))?;
        }
        Command::Job {
            which,
            take_over,
            config,
        } => {
            let which = which.job(take_over)?;
            let cfg = load(&config)?;
            let report = block_on(run::job(&cfg, which, env))?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::Init {
            config,
            organization,
            seed,
            policy_dir,
        } => {
            let cfg = load(&config)?;
            let seed = match seed {
                Some(path) => run::load_seed(&path)?,
                None => default_seed(),
            };
            let policy = match policy_dir {
                Some(dir) => run::load_policy_dir(&dir)?,
                None => Default::default(),
            };
            let commit = block_on(run::init(&cfg, &organization, seed, &policy, env))?;
            println!("Initialized the tree for {organization:?}: commit {commit}");
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// `yggd ask`. The last line on standard error says how it went.
fn ask_cases(
    cfg: &Config,
    slot: ask::Slot,
    cases: &Path,
    out: Option<&Path>,
    parallel: usize,
) -> Result<ExitCode> {
    // Everything that can be wrong is found before the output file is touched.
    let model = ask::model(cfg, slot, &process_env)?;
    let list = ask::load_cases(cases)?;
    let mut out = ask::open_out(out, cases)?;
    if !model.semantic() {
        eprintln!(
            "yggd: {} is a stand-in that compares words: \
             these answers say nothing about a real model.",
            model.id()
        );
    }
    let tally = block_on(ask::ask(model.as_ref(), &list, parallel, out.as_mut()))?;
    eprintln!(
        "yggd: cases: {}, without an answer: {}",
        tally.cases, tally.failed
    );
    Ok(if tally.failed == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// The hash for `auth.tokens` of a token read from input. The line break
/// at the end is not part of the token. Empty input is refused.
pub fn token_hash_of(input: &str) -> Result<String> {
    let token = input.trim_end_matches(['\r', '\n']);
    if token.trim().is_empty() {
        return Err(Error::invalid(
            "no token on standard input; use: printf '%s' \"$TOKEN\" | yggd token-hash",
        ));
    }
    Ok(ygg_mcp::token_hash(token))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn the_command_line_is_consistent() {
        Cli::command().debug_assert();
        let cli = Cli::try_parse_from(["yggd", "dev"]).unwrap();
        match cli.command {
            Command::Dev {
                data_dir,
                listen,
                actor,
                organization,
            } => {
                assert_eq!(data_dir, PathBuf::from(".ygg"));
                assert_eq!(listen, DEFAULT_LISTEN);
                assert_eq!(actor, "dev");
                assert_eq!(organization, "Dev");
            }
            other => panic!("{other:?}"),
        }
        let cli = Cli::try_parse_from(["yggd", "job", "redteam", "--config", "c.yaml"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Job {
                which: JobArg::Redteam,
                ..
            }
        ));
        // Only a person takes over a store, and only sync does it.
        assert_eq!(
            JobArg::Sync.job(false).unwrap(),
            Job::Sync { take_over: false }
        );
        assert_eq!(
            JobArg::Sync.job(true).unwrap(),
            Job::Sync { take_over: true }
        );
        assert!(JobArg::Upkeep.job(true).is_err());
        let line = ["yggd", "job", "sync", "--take-over", "--config", "c.yaml"];
        let cli = Cli::try_parse_from(line).unwrap();
        assert!(matches!(
            cli.command,
            Command::Job {
                take_over: true,
                ..
            }
        ));
        // stdio takes a config or a data folder, not both, and needs --as.
        assert!(
            Cli::try_parse_from([
                "yggd",
                "stdio",
                "--config",
                "c",
                "--data-dir",
                "d",
                "--as",
                "a"
            ])
            .is_err()
        );
        assert!(Cli::try_parse_from(["yggd", "stdio"]).is_err());
        assert!(Cli::try_parse_from(["yggd", "job", "nap", "--config", "c"]).is_err());
    }

    #[test]
    fn token_hash_strips_the_line_break_and_refuses_empty_input() {
        let raw = ["tok", "en"].concat();
        assert_eq!(
            token_hash_of(&format!("{raw}\n")).unwrap(),
            ygg_mcp::token_hash(&raw)
        );
        assert_eq!(
            token_hash_of(&format!("{raw}\r\n")).unwrap(),
            ygg_mcp::token_hash(&raw)
        );
        assert!(token_hash_of("").is_err());
        assert!(token_hash_of("\n").is_err());
        assert!(token_hash_of("  \n").is_err());
    }
}
