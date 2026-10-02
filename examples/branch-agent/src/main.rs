include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn main() {
    if matches!(
        std::env::args().nth(1).as_deref(),
        Some("serve" | "adam-worker" | "worker" | "adam-invoke" | "invoke")
    ) && let Err(error) = branch_agent::borrowed_access::install_from_env()
    {
        eprintln!("Adam model configuration: {error}");
        std::process::exit(1);
    }
    __adam_main();
}
