use anyhow::Result;
use clap::{CommandFactory, Parser, Subcommand};
use clap_complete::CompleteEnv;

mod auth;
mod client;
mod commands;
mod grpc;
mod output;
mod progress;
mod pty;

#[derive(Parser)]
#[command(name = "aenv", version, about = "AENV CLI")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Save server URL and API key
    Auth,
    /// Work on a project with native Codex in an AgentENV sandbox
    Codex(commands::codex::Args),
    /// Build a template from a base image, or with --image, publish the image to the shared repository.
    /// Waits for the build to complete by default; exits non-zero on failure. Use -d to return immediately.
    Pull(commands::pull::Args),
    /// Build a template or image from a local Dockerfile
    Build(Box<commands::build::Args>),
    /// Start a sandbox and attach an interactive shell
    Start(commands::start::Args),
    /// Build and run Compose projects in sandboxes
    Compose(commands::compose::Args),
    /// Run a command in a sandbox
    Exec(commands::exec::Args),
    /// Upload a file to a sandbox
    Upload(commands::upload::Args),
    /// Download a file from a sandbox
    Download(commands::download::Args),
    /// Generate shell completion scripts
    #[command(hide = true)]
    Completion(commands::completion::Args),
    /// Attach an interactive shell to a running sandbox
    #[command(visible_alias = "cn")]
    Connect(commands::connect::Args),
    /// Pause a running sandbox
    Pause(commands::pause::Args),
    /// Resume a paused sandbox
    Resume(commands::resume::Args),
    /// List sandboxes
    #[command(visible_alias = "ls")]
    List(commands::list::Args),
    /// Kill a sandbox
    #[command(visible_alias = "rm")]
    Delete(commands::delete::Args),
    /// Set the sandbox expiration (seconds from now)
    Timeout(commands::timeout::Args),
    /// Snapshot operations
    #[command(visible_alias = "snap")]
    Snapshot(commands::snapshot::Args),
    /// Template operations
    #[command(visible_alias = "templates")]
    Template(commands::template::Args),
    /// Persistent volume operations
    Volume(commands::volume::Args),
    /// Team management (admin API key)
    Team(commands::team::TeamArgs),
    /// Team API key management (admin API key)
    #[command(name = "api-key")]
    ApiKey(commands::team::ApiKeyArgs),
}

/// Chooses rustls's crypto provider for the process. reqwest and ureq enable
/// different providers (aws-lc-rs and ring), so rustls cannot pick a default
/// on its own, and a connection that relies on the default -- the `wss://`
/// BuildKit tunnel of `aenv build` -- panics instead of connecting.
fn install_crypto_provider() {
    // Fails only when a provider is already installed, which serves as well.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

fn main() -> Result<()> {
    install_crypto_provider();
    CompleteEnv::with_factory(Cli::command).complete();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Auth => commands::auth::run(),
        Cmd::Codex(a) => commands::codex::run(a),
        Cmd::Pull(a) => commands::pull::run(a),
        Cmd::Build(a) => commands::build::run(*a),
        Cmd::Start(a) => commands::start::run(a),
        Cmd::Compose(a) => commands::compose::run(a),
        Cmd::Exec(a) => commands::exec::run(a),
        Cmd::Upload(a) => commands::upload::run(a),
        Cmd::Download(a) => commands::download::run(a),
        Cmd::Completion(a) => commands::completion::run(a),
        Cmd::Connect(a) => commands::connect::run(a),
        Cmd::Pause(a) => commands::pause::run(a),
        Cmd::Resume(a) => commands::resume::run(a),
        Cmd::List(a) => commands::list::run(a),
        Cmd::Delete(a) => commands::delete::run(a),
        Cmd::Timeout(a) => commands::timeout::run(a),
        Cmd::Snapshot(a) => commands::snapshot::run(a),
        Cmd::Template(a) => commands::template::run(a),
        Cmd::Volume(a) => commands::volume::run(a),
        Cmd::Team(a) => commands::team::run_team(a),
        Cmd::ApiKey(a) => commands::team::run_api_key(a),
    }
}
