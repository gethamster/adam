//! Backend-side template storage keys: what a backend names a built template after.
//!
//! eve's `runtime/sandbox/keys.ts` template key (ported in `adam-runtime`'s `sandbox_keys`)
//! already hashes the sandbox definition's own inputs: the bootstrap `sourceHash`, its
//! `revalidationKey`, the compiled workspace/skills tree `contentHash` the seed files are
//! materialized from, the compiled generator version and the runtime sandbox contract version.
//! eve builds templates on a hosted service whose build procedure ships with that same package
//! version. adam's backends build templates locally, from inputs that key never sees:
//!
//! - the procedure each backend's `prewarm` runs (bootstrap, then workspace + skills seeding),
//!   which changes with adam's own backend code rather than with the compiled generator version;
//! - the base the template is built from (the Docker base image, the microVM base rootfs),
//!   which is rebuilt in place under a fixed tag or path.
//!
//! [`template_build_key`] folds those into the name a backend stores a template under, so both
//! `create` (which only knows the runtime template key) and `prewarm` derive the same name, and a
//! template built by an older procedure or from an older base is never reused. The seed content
//! itself is already in the runtime key; [`seed_files_fingerprint`] lets a backend also stamp the
//! exact seeds a template was built from and rebuild when a prewarm sees different ones.

use adam_definitions::sandbox::SandboxSeedFile;

/// Version of adam's backend template build procedure.
///
/// Bump whenever what a backend's `prewarm` writes into a template changes in a way the runtime
/// template key cannot see. History:
///
/// - 1: templates committed without workspace seeding (prewarm dropped its seed files).
/// - 2: prewarm runs `bootstrap`, then seeds the compiled workspace resources and static skills
///   (`$HOME/.agents/skills`) into the template.
pub const SANDBOX_TEMPLATE_BUILD_VERSION: u32 = 2;

/// The adam framework version whose backend code builds the template.
pub const SANDBOX_FRAMEWORK_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Inputs to [`template_build_key`].
#[derive(Clone, Copy, Debug)]
pub struct TemplateBuildKeyInput<'a> {
    /// The runtime template key the session layer derived (eve's `templateKey`).
    pub template_key: &'a str,
    /// The backend building the template (`SandboxBackend::name`).
    pub backend_name: &'a str,
    /// Identity of the base the template is built from (e.g. the Docker base image id), when the
    /// backend builds from a mutable base.
    pub base: Option<&'a str>,
}

/// The name a backend stores the template for `input.template_key` under.
///
/// The runtime key stays a readable prefix; the suffix hashes the build procedure version, the
/// framework version, the backend and the base identity.
pub fn template_build_key(input: TemplateBuildKeyInput<'_>) -> String {
    template_build_key_with(
        input,
        SANDBOX_TEMPLATE_BUILD_VERSION,
        SANDBOX_FRAMEWORK_VERSION,
    )
}

fn template_build_key_with(
    input: TemplateBuildKeyInput<'_>,
    build_version: u32,
    framework_version: &str,
) -> String {
    let mut hasher = blake3::Hasher::new();
    for part in [
        build_version.to_string().as_str(),
        framework_version,
        input.backend_name,
        input.base.unwrap_or(""),
    ] {
        hasher.update(part.as_bytes());
        hasher.update(&[0]);
    }
    let digest = hasher.finalize().to_hex();
    format!("{}-b{}", input.template_key, &digest[..12])
}

/// A stable fingerprint of exactly the seed files a template was built from.
///
/// Order-independent (seeds are keyed by path) and sensitive to every path and byte of content.
pub fn seed_files_fingerprint(seed_files: &[SandboxSeedFile]) -> String {
    let mut files: Vec<&SandboxSeedFile> = seed_files.iter().collect();
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let mut hasher = blake3::Hasher::new();
    for file in files {
        hasher.update(&(file.path.len() as u64).to_le_bytes());
        hasher.update(file.path.as_bytes());
        hasher.update(&(file.content.len() as u64).to_le_bytes());
        hasher.update(&file.content);
    }
    hasher.finalize().to_hex()[..32].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn input(base: Option<&str>) -> TemplateBuildKeyInput<'_> {
        TemplateBuildKeyInput {
            template_key: "eve-sbx-tpl-docker-scope-abc",
            backend_name: "docker",
            base,
        }
    }

    fn seed(path: &str, content: &'static [u8]) -> SandboxSeedFile {
        SandboxSeedFile {
            path: path.into(),
            content: Bytes::from_static(content),
        }
    }

    #[test]
    fn is_stable_and_keeps_the_runtime_key_as_a_prefix() {
        let key = template_build_key(input(Some("sha256:base")));
        assert_eq!(key, template_build_key(input(Some("sha256:base"))));
        assert!(key.starts_with("eve-sbx-tpl-docker-scope-abc-b"));
    }

    #[test]
    fn rotates_when_the_base_changes() {
        assert_ne!(
            template_build_key(input(Some("sha256:old"))),
            template_build_key(input(Some("sha256:new")))
        );
        assert_ne!(
            template_build_key(input(None)),
            template_build_key(input(Some("sha256:new")))
        );
    }

    #[test]
    fn rotates_when_the_build_procedure_or_framework_version_changes() {
        let current = template_build_key_with(input(None), 2, "0.1.0");
        assert_ne!(current, template_build_key_with(input(None), 1, "0.1.0"));
        assert_ne!(current, template_build_key_with(input(None), 2, "0.2.0"));
    }

    #[test]
    fn rotates_per_backend() {
        let docker = template_build_key(input(None));
        let microvm = template_build_key(TemplateBuildKeyInput {
            backend_name: "microvm",
            ..input(None)
        });
        assert_ne!(docker, microvm);
    }

    #[test]
    fn seed_fingerprint_changes_with_seed_content() {
        let before = seed_files_fingerprint(&[seed("skills/a/SKILL.md", b"v1")]);
        let after = seed_files_fingerprint(&[seed("skills/a/SKILL.md", b"v2")]);
        assert_ne!(before, after);
    }

    #[test]
    fn seed_fingerprint_changes_with_paths_and_added_files() {
        let one = seed_files_fingerprint(&[seed("a.txt", b"x")]);
        assert_ne!(one, seed_files_fingerprint(&[seed("b.txt", b"x")]));
        assert_ne!(
            one,
            seed_files_fingerprint(&[seed("a.txt", b"x"), seed("b.txt", b"")])
        );
        assert_ne!(one, seed_files_fingerprint(&[]));
    }

    #[test]
    fn seed_fingerprint_ignores_order_and_frames_boundaries() {
        assert_eq!(
            seed_files_fingerprint(&[seed("a", b"1"), seed("b", b"2")]),
            seed_files_fingerprint(&[seed("b", b"2"), seed("a", b"1")])
        );
        assert_ne!(
            seed_files_fingerprint(&[seed("ab", b"c")]),
            seed_files_fingerprint(&[seed("a", b"bc")])
        );
    }
}
