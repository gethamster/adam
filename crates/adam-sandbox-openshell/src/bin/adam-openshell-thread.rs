//! Host lifecycle owner for whole-thread OpenShell environments.
//! Gateway credentials stay in the operator's configured CLI state; output is
//! provider identity only. Usage:
//!   adam-openshell-thread <create|wake|stop> --cli PATH --gateway NAME
//!     --config-home DIR --state-home DIR --tls-dir DIR --image sha256:...
//!     --name NAME [--sandbox-id ID --generation N] [--policy FILE --provider P -- CMD...]
use adam_sandbox_openshell::{OpenShellConfig, thread::ThreadEnvironments};
use std::{collections::BTreeMap, path::PathBuf};

/// Named flags, repeated providers and the trailing workload command.
type Parsed = (BTreeMap<String, String>, Vec<String>, Vec<String>);

fn parse(args: &[String]) -> Result<Parsed, String> {
    let mut values = BTreeMap::new();
    let mut providers = Vec::new();
    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        if flag == "--" {
            return Ok((values, providers, iter.cloned().collect()));
        }
        let key = flag
            .strip_prefix("--")
            .ok_or_else(|| format!("unexpected argument {flag}"))?;
        let value = iter.next().ok_or_else(|| format!("{flag} needs a value"))?;
        if key == "provider" {
            providers.push(value.clone());
        } else if values.insert(key.to_owned(), value.clone()).is_some() {
            return Err(format!("{flag} repeated"));
        }
    }
    Ok((values, providers, Vec::new()))
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = run(&args).await;
    match result {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(1);
        }
    }
}

async fn run(args: &[String]) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let (action, rest) = args.split_first().ok_or("missing action")?;
    let (values, providers, command) = parse(rest)?;
    let get = |key: &str| {
        values
            .get(key)
            .cloned()
            .ok_or_else(|| format!("--{key} is required"))
    };
    let environments = ThreadEnvironments::new(OpenShellConfig {
        cli: PathBuf::from(get("cli")?),
        gateway: get("gateway")?,
        config_home: PathBuf::from(get("config-home")?),
        state_home: PathBuf::from(get("state-home")?),
        tls_directory: PathBuf::from(get("tls-dir")?),
        image: get("image")?,
    })?;
    let name = get("name")?;
    let environment = match action.as_str() {
        "create" => {
            environments
                .create(&name, &PathBuf::from(get("policy")?), &providers, &command)
                .await?
        }
        "wake" => {
            environments
                .wake(&name, &get("sandbox-id")?, get("generation")?.parse()?)
                .await?
        }
        "stop" => {
            environments
                .stop(&name, &get("sandbox-id")?, get("generation")?.parse()?)
                .await?
        }
        other => return Err(format!("unknown action {other}").into()),
    };
    Ok(serde_json::to_string(&environment)?)
}
