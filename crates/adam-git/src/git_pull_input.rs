//! One explicit fast-forward-only pull; source configuration never chooses the target.
use adam_definitions::BoxError;

#[derive(Clone)]
pub(crate) struct GitPullCommand {
    pub argv: Vec<String>,
    pub repository: String,
    pub url: String,
    pub reference: String,
}

pub(crate) fn validate(argv: &[String]) -> Result<GitPullCommand, BoxError> {
    if argv.len() != 5 || argv[0] != "git" || argv[1] != "pull" || argv[2] != "--ff-only" {
        return Err("Use git pull --ff-only https://github.com/owner/name.git refs/heads/branch without additional options or destinations.".into());
    }
    let fetch = crate::git_fetch_input::validate(&[
        "git".into(),
        "fetch".into(),
        argv[3].clone(),
        argv[4].clone(),
    ])?;
    Ok(GitPullCommand {
        argv: argv.to_vec(),
        repository: fetch.repository,
        url: fetch.url,
        reference: fetch.reference,
    })
}
