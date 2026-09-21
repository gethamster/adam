//! Authored module file naming (eve `setup/scaffold/update/module-files.ts`).
//!
//! eve authors channels/connections/tools in any of six JS/TS module
//! extensions. Every adam module is Rust, so the extension set collapses to
//! one: `.rs`.

/// Extensions an authored adam module file may use.
pub const SUPPORTED_AUTHORED_MODULE_FILE_EXTENSIONS: &[&str] = &[".rs"];

/// The base name of `name` when it ends in a supported extension, or `None`.
pub fn get_supported_module_base_name(name: &str) -> Option<&str> {
    for extension in SUPPORTED_AUTHORED_MODULE_FILE_EXTENSIONS {
        if let Some(base) = name.strip_suffix(extension)
            && !base.is_empty()
        {
            return Some(base);
        }
    }
    None
}

/// True when `name`'s supported-extension base name equals `base_name`.
pub fn matches_supported_module_base_name(name: &str, base_name: &str) -> bool {
    get_supported_module_base_name(name) == Some(base_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_the_rs_extension() {
        assert_eq!(get_supported_module_base_name("slack.rs"), Some("slack"));
    }

    #[test]
    fn refuses_an_empty_base_name() {
        assert_eq!(get_supported_module_base_name(".rs"), None);
    }

    #[test]
    fn refuses_an_unsupported_extension() {
        assert_eq!(get_supported_module_base_name("slack.ts"), None);
        assert_eq!(get_supported_module_base_name("slack"), None);
    }

    #[test]
    fn matches_by_base_name() {
        assert!(matches_supported_module_base_name(
            "connection.rs",
            "connection"
        ));
        assert!(!matches_supported_module_base_name(
            "connection.rs",
            "other"
        ));
    }
}
