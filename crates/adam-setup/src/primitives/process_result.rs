//! Complete process evidence for one package-manager command
//! (eve `setup/primitives/pm/process-result.ts`).

const MAX_CAPTURED_STDOUT_BYTES: usize = 64 * 1024;

/// How a package-manager process ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PackageManagerProcessTermination {
    Exit {
        code: i32,
    },
    Signal {
        signal: String,
    },
    Aborted {
        reason: Option<String>,
    },
    SpawnError {
        code: Option<String>,
        message: String,
    },
}

/// The command a result describes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageManagerCommand {
    pub executable: String,
    pub args: Vec<String>,
    pub cwd: String,
}

/// The complete evidence one package-manager command produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageManagerProcessResult {
    pub command: PackageManagerCommand,
    pub termination: PackageManagerProcessTermination,
    /// Byte-bounded stdout for commands whose caller needs to interpret it.
    pub stdout: String,
}

/// Whether the command exited cleanly.
pub fn result_succeeded(result: &PackageManagerProcessResult) -> bool {
    matches!(
        result.termination,
        PackageManagerProcessTermination::Exit { code: 0 }
    )
}

/// Collects a byte-bounded copy of a command's stdout.
#[derive(Debug)]
pub struct PackageProcessStdoutCollector {
    command: PackageManagerCommand,
    max_captured_bytes: usize,
    stdout: String,
    captured_bytes: usize,
}

impl PackageProcessStdoutCollector {
    pub fn new(command: PackageManagerCommand) -> Self {
        Self::with_limit(command, MAX_CAPTURED_STDOUT_BYTES)
    }

    pub fn with_limit(command: PackageManagerCommand, max_captured_bytes: usize) -> Self {
        Self {
            command,
            max_captured_bytes,
            stdout: String::new(),
            captured_bytes: 0,
        }
    }

    /// Appends a chunk, stopping at the byte budget on a character boundary.
    pub fn write(&mut self, chunk: &[u8]) {
        let text = String::from_utf8_lossy(chunk);
        for character in text.chars() {
            let character_bytes = character.len_utf8();
            if self.captured_bytes + character_bytes > self.max_captured_bytes {
                return;
            }
            self.stdout.push(character);
            self.captured_bytes += character_bytes;
        }
    }

    pub fn result(
        self,
        termination: PackageManagerProcessTermination,
    ) -> PackageManagerProcessResult {
        PackageManagerProcessResult {
            command: self.command,
            termination,
            stdout: self.stdout,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command() -> PackageManagerCommand {
        PackageManagerCommand {
            executable: "cargo".to_string(),
            args: vec!["fetch".to_string()],
            cwd: "/tmp".to_string(),
        }
    }

    #[test]
    fn result_succeeded_only_for_a_zero_exit() {
        let ok = PackageManagerProcessResult {
            command: command(),
            termination: PackageManagerProcessTermination::Exit { code: 0 },
            stdout: String::new(),
        };
        assert!(result_succeeded(&ok));
        let failed = PackageManagerProcessResult {
            termination: PackageManagerProcessTermination::Exit { code: 1 },
            ..ok.clone()
        };
        assert!(!result_succeeded(&failed));
        let signalled = PackageManagerProcessResult {
            termination: PackageManagerProcessTermination::Signal {
                signal: "SIGTERM".to_string(),
            },
            ..ok
        };
        assert!(!result_succeeded(&signalled));
    }

    #[test]
    fn captures_stdout_up_to_the_byte_budget() {
        let mut collector = PackageProcessStdoutCollector::with_limit(command(), 4);
        collector.write(b"abcdef");
        let result = collector.result(PackageManagerProcessTermination::Exit { code: 0 });
        assert_eq!(result.stdout, "abcd");
    }

    #[test]
    fn never_splits_a_multibyte_character_at_the_budget() {
        let mut collector = PackageProcessStdoutCollector::with_limit(command(), 4);
        collector.write("aa\u{00e9}\u{00e9}".as_bytes());
        let result = collector.result(PackageManagerProcessTermination::Exit { code: 0 });
        assert_eq!(result.stdout, "aa\u{00e9}");
    }

    #[test]
    fn carries_the_command_into_the_result() {
        let collector = PackageProcessStdoutCollector::new(command());
        let result = collector.result(PackageManagerProcessTermination::Aborted { reason: None });
        assert_eq!(result.command.executable, "cargo");
        assert_eq!(result.command.cwd, "/tmp");
    }
}
