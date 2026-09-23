//! The Web Chat client file set (eve `setup/scaffold/create/web-template.ts`).
//!
//! eve's version of this file is generated from a full Next.js chat app
//! (`app/_components/agent-chat.tsx`, `components/ai-elements/*`, dozens of
//! files) because eve's web client is a Next.js/React app. adam's plan calls
//! for a Rust/WASM web client instead (see `SHARED.md`), so this emits a
//! deliberately minimal crate rather than porting eve's React component tree
//! file-for-file: a manifest (`web/Cargo.toml`, the `package.json`
//! counterpart), an entry point (`web/src/lib.rs`, the
//! `app/_components/agent-chat.tsx` counterpart), and a host page
//! (`web/index.html`, the `app/layout.tsx`/`app/page.tsx` counterpart) — the
//! same file-set *shape* eve's template has (manifest + entry + host page),
//! with eve's several dozen supporting UI components reduced to the one
//! minimal entry point a Rust/WASM client needs to be buildable. Authors
//! replace `web/src/lib.rs`'s placeholder UI with their own.
//!
//! `update::web_options` resolves the same option surface eve's
//! `web-options.ts` exposes (the adam package version, here — eve's much
//! larger npm catalog has no adam analogue) and is the only other module that
//! reaches into this file set.

use std::collections::BTreeMap;
use std::path::PathBuf;

use minijinja::{Environment, context};

use crate::scaffold::distribution::adam_crate_dependency;
use crate::{SetupError, SetupResult};

const WEB_CARGO_TOML_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/web/Cargo.toml.jinja");
const WEB_LIB_RS_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/web/lib.rs.jinja");
const WEB_INDEX_HTML_TEMPLATE: &str =
    include_str!("../../../templates/scaffold/create/web/index.html.jinja");

/// The relative path of the Web Chat client's manifest, for callers that need
/// to reference it without rendering the whole file set (mirrors eve's
/// `WEB_CHANNEL_PATH`-style path constants).
pub const WEB_CARGO_TOML_PATH: &str = "web/Cargo.toml";
pub const WEB_LIB_RS_PATH: &str = "web/src/lib.rs";
pub const WEB_INDEX_HTML_PATH: &str = "web/index.html";

/// Renders the Web Chat client's file set for `app_name`, in write order.
///
/// `adam_path` is the local-checkout override ([`crate::scaffold::distribution`]): `adam-client`
/// becomes a path dependency under it instead of the release-tagged git dependency.
pub fn web_app_template_files(
    app_name: &str,
    adam_version: &str,
    adam_path: Option<&str>,
) -> SetupResult<Vec<(String, String)>> {
    let mut env = Environment::new();
    for (name, source) in [
        ("Cargo.toml", WEB_CARGO_TOML_TEMPLATE),
        ("lib.rs", WEB_LIB_RS_TEMPLATE),
        ("index.html", WEB_INDEX_HTML_TEMPLATE),
    ] {
        env.add_template(name, source)
            .map_err(|error| SetupError::message(format!("{name}: {error}")))?;
    }
    let ctx = context! {
        app_name => app_name,
        adam_client_dependency => adam_crate_dependency("adam-client", adam_version, adam_path),
    };
    let render = |name: &str| -> SetupResult<String> {
        env.get_template(name)
            .and_then(|template| template.render(&ctx))
            .map_err(|error| SetupError::message(format!("render {name}: {error}")))
    };
    Ok(vec![
        (WEB_CARGO_TOML_PATH.to_string(), render("Cargo.toml")?),
        (WEB_LIB_RS_PATH.to_string(), render("lib.rs")?),
        (WEB_INDEX_HTML_PATH.to_string(), render("index.html")?),
    ])
}

/// The same file set as a map, for callers that want lookup rather than
/// write order (eve's `WEB_APP_TEMPLATE_FILES` shape).
pub fn web_app_template_file_map(
    app_name: &str,
    adam_version: &str,
    adam_path: Option<&str>,
) -> SetupResult<BTreeMap<PathBuf, String>> {
    Ok(web_app_template_files(app_name, adam_version, adam_path)?
        .into_iter()
        .map(|(path, content)| (PathBuf::from(path), content))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_every_file_with_the_app_name_stamped_in() {
        let files = web_app_template_files("my-agent", "1.2.3", None).expect("render");
        let paths: Vec<&str> = files.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(
            paths,
            vec![WEB_CARGO_TOML_PATH, WEB_LIB_RS_PATH, WEB_INDEX_HTML_PATH]
        );
        let cargo_toml = &files[0].1;
        assert!(cargo_toml.contains("my-agent-web"));
        assert!(cargo_toml.contains(
            "adam-client = { git = \"https://github.com/gethamster/adam\", tag = \"v1.2.3\" }"
        ));
        let index_html = &files[2].1;
        assert!(index_html.contains("my-agent"));
    }
}
