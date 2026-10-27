//! Bootstrap policy for an explicitly unconfigured native tenant.

use std::io;
use std::net::SocketAddr;

pub(super) fn run(args: &[String]) -> io::Result<()> {
    if args
        .iter()
        .any(|arg| matches!(arg.as_str(), "-h" | "--help"))
    {
        print!("{}", adam::entry::USAGE);
        return Ok(());
    }
    if args.first().map(String::as_str) != Some("serve") {
        return Err(invalid(
            "worker and invoke are unavailable until tenant setup is complete",
        ));
    }
    if let Some(bind) = serve_bind(&args[1..])? {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(adam_runs::setup_only::serve(
                bind,
                adam_runs::setup_only::Component::Discovery,
            ))?;
    }
    Ok(())
}

fn serve_bind(args: &[String]) -> io::Result<Option<SocketAddr>> {
    if args
        .iter()
        .any(|arg| matches!(arg.as_str(), "-h" | "--help"))
    {
        return Ok(None);
    }
    parse_bind(args, None).map(Some)
}

fn parse_bind(args: &[String], selected: Option<SocketAddr>) -> io::Result<SocketAddr> {
    let (value, remaining) = match args {
        [] => return Ok(selected.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 3000)))),
        [flag, value, tail @ ..] if flag == "--bind" => (value.as_str(), tail),
        [arg, tail @ ..] if arg.starts_with("--bind=") => (&arg[7..], tail),
        _ => {
            return Err(invalid(
                "setup-only serve accepts only --bind LOOPBACK:PORT",
            ));
        }
    };
    if selected.is_some() {
        return Err(invalid("--bind must be specified only once"));
    }
    let bind = value
        .parse()
        .map_err(|_| invalid("invalid setup-only bind address"))?;
    let bind = adam_runs::setup_only::validate_bind(bind)?;
    parse_bind(remaining, Some(bind))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn serve_uses_only_validated_loopback_binds() {
        assert_eq!(
            serve_bind(&args(&[])).unwrap(),
            Some("127.0.0.1:3000".parse().unwrap())
        );
        for arguments in [
            args(&["--bind", "127.0.0.1:17400"]),
            args(&["--bind=127.0.0.1:17400"]),
        ] {
            assert_eq!(
                serve_bind(&arguments).unwrap(),
                Some("127.0.0.1:17400".parse().unwrap())
            );
        }
        assert_eq!(
            serve_bind(&args(&["--bind", "[::1]:17400"])).unwrap(),
            Some("[::1]:17400".parse().unwrap())
        );
    }

    #[test]
    fn malformed_or_public_binds_and_unknown_options_are_rejected() {
        for arguments in [
            args(&["--bind"]),
            args(&["--bind", "garbage"]),
            args(&["--bind", "0.0.0.0:17400"]),
            args(&["--bind=10.0.0.1:17400"]),
            args(&["--bind", "127.0.0.1:17400", "--bind=127.0.0.1:17401"]),
            args(&["--unknown"]),
        ] {
            assert!(serve_bind(&arguments).is_err(), "{arguments:?}");
        }
    }

    #[test]
    fn help_does_not_start_a_listener() {
        assert_eq!(serve_bind(&args(&["--help"])).unwrap(), None);
        assert_eq!(serve_bind(&args(&["-h"])).unwrap(), None);
    }
}
