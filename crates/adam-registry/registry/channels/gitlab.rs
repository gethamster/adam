//! GitLab merge request and issue discussions. Read secrets from the shared vault or environment.
adam::export!({
    let config = adam::channels::gitlab::GitLabAdapterConfig::from_values(|key| {
        adam::channels::credential("gitlab").value(key)
    })
    .expect("GitLab requires GITLAB_TOKEN and a webhook signing or secret token");
    adam::channels::gitlab::gitlab_channel(config)
        .expect("GitLab configuration is invalid")
        .into_export()
});
