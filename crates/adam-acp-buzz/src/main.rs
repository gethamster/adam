//! The `adam-acp-buzz` binary: a thin CLI wrapper over the library functions in
//! `adam_acp_buzz::{install_flow, harness, target, proxy}`, matching eve's `cli.ts`.

// Same rationale as `lib.rs`: a standalone CLI process, not a workflow body.
#![allow(clippy::disallowed_methods)]

use std::collections::HashMap;
use std::path::PathBuf;

use clap::{Parser, Subcommand};

use adam_acp_buzz::environment::SHARED_PRINCIPAL_OPT_IN;
use adam_acp_buzz::harness::{
    BuildHarnessDefinitionOptions, build_harness_definition, default_harness_directory,
    install_harness, uninstall_harness,
};
use adam_acp_buzz::install_flow::{
    InstallPrompter, InstallTarget, TerminalPrompter, choose_install_target,
    classify_remote_target, classify_target, confirm_install,
};
use adam_acp_buzz::proxy::{ProxyOptions, run_proxy};
use adam_acp_buzz::target::{DEFAULT_ADAM_BIN, read_local_target_info, read_remote_target_info};

#[derive(Parser)]
#[command(
    name = "adam-acp-buzz",
    about = "Presents an adam agent to Buzz over ACP.",
    after_help = "A positional target may be a local application directory or an HTTP(S) deployment URL. Running install without a target starts the interactive setup flow."
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    /// Local application directory or deployed URL (only for the default `run` behavior).
    target: Option<String>,

    #[arg(long = "local", conflicts_with = "url")]
    local: Option<PathBuf>,
    #[arg(long = "url", conflicts_with = "local")]
    url: Option<String>,
    #[arg(long = "allow-shared-principal")]
    allow_shared_principal: bool,
    #[arg(short = 'y', long = "yes")]
    yes: bool,
    #[arg(long = "adam-bin", env = "ADAM_BIN", default_value = DEFAULT_ADAM_BIN)]
    adam_bin: String,
    #[arg(long = "buzz-cli", env = "BUZZ_CLI")]
    buzz_cli: Option<String>,
    #[arg(long = "harness-dir")]
    harness_dir: Option<PathBuf>,
    #[arg(long = "model", env = "ADAM_MODEL_ID")]
    model: Option<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Interactively (or non-interactively, with --local/--url --yes) install the Buzz harness.
    Install {
        target: Option<String>,
        #[arg(long = "local", conflicts_with = "url")]
        local: Option<PathBuf>,
        #[arg(long = "url", conflicts_with = "local")]
        url: Option<String>,
        #[arg(long = "allow-shared-principal")]
        allow_shared_principal: bool,
        #[arg(short = 'y', long = "yes")]
        yes: bool,
    },
    /// Remove the installed Buzz harness.
    Uninstall,
    /// Print the resolved target's name, authored model, and executable paths.
    Doctor { target: Option<String> },
}

fn default_buzz_cli() -> String {
    #[cfg(target_os = "macos")]
    {
        let bundled = "/Applications/Buzz.app/Contents/MacOS/buzz";
        if std::path::Path::new(bundled).exists() {
            return bundled.to_string();
        }
    }
    "buzz".to_string()
}

fn resolve_explicit_target(
    target: Option<&str>,
    local: Option<&PathBuf>,
    url: Option<&str>,
    cwd: &std::path::Path,
) -> Result<Option<InstallTarget>, adam_acp_buzz::BoxError> {
    if let Some(local) = local {
        return Ok(Some(InstallTarget::Local {
            directory: cwd.join(local),
        }));
    }
    if let Some(url) = url {
        return Ok(Some(classify_remote_target(url)?));
    }
    match target {
        Some(target) => Ok(Some(classify_target(target, cwd)?)),
        None => Ok(None),
    }
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("[adam-acp-buzz] {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), adam_acp_buzz::BoxError> {
    let cli = Cli::parse();
    let cwd = std::env::var("ADAM_APP_DIR")
        .map(PathBuf::from)
        .unwrap_or(std::env::current_dir()?);
    let buzz_cli = cli.buzz_cli.clone().unwrap_or_else(default_buzz_cli);

    match cli.command {
        Some(Command::Install {
            target,
            local,
            url,
            allow_shared_principal,
            yes,
        }) => {
            run_install(InstallArgs {
                target,
                local,
                url,
                allow_shared_principal,
                yes,
                cwd,
                adam_bin: cli.adam_bin,
                buzz_cli,
                harness_dir: cli.harness_dir,
                model: cli.model,
            })
            .await
        }
        Some(Command::Uninstall) => {
            let directory = match cli.harness_dir {
                Some(directory) => directory,
                None => {
                    default_harness_directory(&std::env::vars().collect(), std::env::consts::OS)?
                }
            };
            let path = uninstall_harness(&directory).await?;
            println!("Removed the adam Buzz harness at {}", path.display());
            Ok(())
        }
        Some(Command::Doctor { target }) => {
            let explicit = resolve_explicit_target(target.as_deref(), None, None, &cwd)?;
            let info = resolve_target_info(explicit.as_ref(), &cli.adam_bin, &cwd).await?;
            println!("adam target: {}", info.name);
            println!("authored model: {}", info.model_id);
            println!("adam executable: {}", cli.adam_bin);
            println!("Buzz CLI: {buzz_cli}");
            Ok(())
        }
        None => {
            let explicit = resolve_explicit_target(
                cli.target.as_deref(),
                cli.local.as_ref(),
                cli.url.as_deref(),
                &cwd,
            )?;
            let model_id = match &cli.model {
                Some(model) => Some(model.clone()),
                None => match resolve_target_info(explicit.as_ref(), &cli.adam_bin, &cwd).await {
                    Ok(info) => Some(info.model_id),
                    Err(error) => {
                        eprintln!("[adam-acp-buzz] could not discover the authored model: {error}");
                        None
                    }
                },
            };

            let mut environment: HashMap<String, String> = std::env::vars().collect();
            if cli.allow_shared_principal {
                environment.insert(SHARED_PRINCIPAL_OPT_IN.to_string(), "1".to_string());
            }
            let (proxy_cwd, target_url) = match explicit {
                Some(InstallTarget::Local { directory }) => (directory, None),
                Some(InstallTarget::Remote { url }) => (cwd.clone(), Some(url)),
                None => (cwd.clone(), None),
            };
            let publication_state_directory = std::env::var("BUZZ_PUBLISH_STATE_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|_| directories_next_buzz_publications());
            let publish_timeout_ms: u64 = std::env::var("BUZZ_PUBLISH_TIMEOUT_MS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(20_000);

            run_proxy(ProxyOptions {
                adam_bin: cli.adam_bin,
                buzz_cli,
                cwd: proxy_cwd,
                environment,
                input: Box::new(tokio::io::stdin()),
                output: Box::new(tokio::io::stdout()),
                model_id,
                publication_state_directory,
                publish_timeout: std::time::Duration::from_millis(publish_timeout_ms),
                target: target_url,
            })
            .await
        }
    }
}

fn directories_next_buzz_publications() -> PathBuf {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join(".buzz")
        .join("adam-acp-buzz")
        .join("publications")
}

struct InstallArgs {
    target: Option<String>,
    local: Option<PathBuf>,
    url: Option<String>,
    allow_shared_principal: bool,
    yes: bool,
    cwd: PathBuf,
    adam_bin: String,
    buzz_cli: String,
    harness_dir: Option<PathBuf>,
    model: Option<String>,
}

async fn run_install(args: InstallArgs) -> Result<(), adam_acp_buzz::BoxError> {
    let explicit_target = resolve_explicit_target(
        args.target.as_deref(),
        args.local.as_ref(),
        args.url.as_deref(),
        &args.cwd,
    )?;
    let interactive = is_interactive_terminal();
    let prompter = if interactive {
        Some(TerminalPrompter)
    } else {
        None
    };
    let prompter_ref: Option<&dyn InstallPrompter> = prompter.as_ref().map(|p| p as _);
    if let Some(prompter) = &prompter {
        prompter.intro("adam + Buzz", "Connect an adam agent to Buzz.");
    }

    let target = choose_install_target(&args.cwd, explicit_target, interactive, prompter_ref)?;
    let info = match &target {
        InstallTarget::Local { directory } => {
            read_local_target_info(&args.adam_bin, directory).await?
        }
        InstallTarget::Remote { url } => read_remote_target_info(url).await?,
    };

    let directory = match &args.harness_dir {
        Some(directory) => directory.clone(),
        None => default_harness_directory(&std::env::vars().collect(), std::env::consts::OS)?,
    };
    println!("Found {}", info.name);
    println!("Authored model: {}", info.model_id);
    match &target {
        InstallTarget::Local { directory } => println!("Target: {}", directory.display()),
        InstallTarget::Remote { url } => println!("Target: {url}"),
    }
    println!("Buzz CLI: {}", args.buzz_cli);
    println!(
        "{}",
        if args.allow_shared_principal {
            "Author gate: shared adam authentication explicitly enabled"
        } else {
            "Author gate: Buzz Respond to must remain Owner only"
        }
    );
    println!(
        "Harness: {}",
        directory.join("adam-acp-buzz.json").display()
    );

    if !confirm_install(interactive, args.yes, prompter_ref)? {
        println!("No changes made.");
        return Ok(());
    }

    let exe_path = std::env::current_exe()?.to_string_lossy().to_string();
    let model_id = args.model.unwrap_or(info.model_id);
    let definition = build_harness_definition(BuildHarnessDefinitionOptions {
        buzz_cli: &args.buzz_cli,
        cli_path: &exe_path,
        model_id: &model_id,
        exe_path: &exe_path,
        target: match &target {
            InstallTarget::Remote { url } => Some(url.as_str()),
            InstallTarget::Local { .. } => None,
        },
        app_directory: match &target {
            InstallTarget::Local { directory } => Some(directory.to_str().unwrap_or_default()),
            InstallTarget::Remote { .. } => None,
        },
        allow_shared_principal: args.allow_shared_principal,
    });
    let path = install_harness(&directory, &definition).await?;

    println!("Installed the adam Buzz harness at {}", path.display());
    println!(
        "{}",
        if args.allow_shared_principal {
            "Shared-principal mode is enabled: every sender accepted by Buzz will use the same adam authentication and connections."
        } else {
            "Keep the Buzz agent's Respond to setting on Owner only."
        }
    );
    println!("Reopen Buzz, then select adam as the agent harness.");
    Ok(())
}

async fn resolve_target_info(
    explicit: Option<&InstallTarget>,
    adam_bin: &str,
    cwd: &std::path::Path,
) -> Result<adam_acp_buzz::target::AdamTargetInfo, adam_acp_buzz::BoxError> {
    match explicit {
        Some(InstallTarget::Remote { url }) => read_remote_target_info(url).await,
        Some(InstallTarget::Local { directory }) => {
            read_local_target_info(adam_bin, directory).await
        }
        None => read_local_target_info(adam_bin, cwd).await,
    }
}

fn is_interactive_terminal() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal() && std::io::stdout().is_terminal()
}
