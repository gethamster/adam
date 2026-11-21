adam::export!(
    adam_channel_engage::engage_channel(
        adam_channel_engage::EngageInstallation::from_env()
            .and_then(|config| config.channel_config())
            .expect("valid Engage installation configuration")
    )
    .expect("valid Engage channel")
    .into_export()
);
