//! Optional Git tools. Configure a typed credential source and mandatory caller authorizer
//! before enabling authenticated tools; see docs/guides/github.md for current provider support.
adam::mount!(adam_git, adam_git::Config::default());
