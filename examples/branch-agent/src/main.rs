include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

mod setup_startup;

fn main() {
    if let Err(error) = run() {
        eprintln!("Adam startup: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let runtime_command = matches!(
        args.first().map(String::as_str),
        Some("serve" | "adam-worker" | "worker" | "adam-invoke" | "invoke")
    );
    if adam_runs::setup_only::enabled_from_env()? && runtime_command {
        setup_startup::run(&args)?;
        return Ok(());
    }
    if runtime_command && let Err(error) = branch_agent::borrowed_access::install_from_env() {
        eprintln!("Adam model configuration: {error}");
        std::process::exit(1);
    }
    __adam_main();
    Ok(())
}
