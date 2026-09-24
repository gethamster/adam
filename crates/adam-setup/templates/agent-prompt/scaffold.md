## Scaffold

First settle the target: a new project, or the agent added to an existing
directory? For a new project, propose a name and ask the user to confirm it;
for an existing one, ask for the directory.

For a new project, run (`--channel-web` is only for users who want Web Chat):

    adam init <name>

This creates the project, fetches its dependencies, and initializes Git. Since
a coding agent launched init, it prints a development handoff instead of
starting the interactive terminal UI.

If the user wants a reusable extension package instead of an agent, run
`adam extension init <name>` and follow that command's next steps.

For an existing crate, run `adam init` from its directory, or pass its path
with `adam init path/to/app`. This adds the agent and missing dependencies
while leaving the existing Git repository and project files alone. Append
`--model provider/model-id` or `--reasoning effort` to either init command
when the user chose those settings. If init cannot be used, add
`adam`, `adam-build`, `schemars`, `serde`, and `serde_json` to `Cargo.toml` by
hand; manual installation does not add the scaffold's other files.
