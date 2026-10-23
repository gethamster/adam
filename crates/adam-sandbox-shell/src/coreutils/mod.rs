//! Hand-rolled coreutils builtins the interpreter registers for the commands `brush-core` and
//! `brush-builtins` leave to an external binary (`ls`, `cat`, `grep`, `find`, `sed`, `head`,
//! `tail`, `wc`, `mkdir`, `rm`, `cp`, `mv`, `touch`, `sort`, `uniq`, `tr`, `cut`, `basename`,
//! `dirname`, `env`).
//!
//! # Why hand-rolled instead of the `uu_*` uutils crates
//!
//! The plan's default choice was the `uu_*` uutils crates. Each one was inspected
//! (`uu_cat`, `uucore`) before deciding against them: their `uumain(args) -> UResult<()>`
//! entry points write directly to the real process's `std::io::stdout()`/`stderr()` (via
//! `uucore`'s global writer helpers) with no way to redirect that to a per-invocation buffer.
//! Wiring them up would mean serializing *every* sandboxed command, across *every* concurrent
//! session in this process, through a single real stdout/stderr — unacceptable for a backend
//! meant to host multiple live sandbox sessions in one server process. `brush-core`'s own
//! builtin contract, by contrast, hands each invocation an `ExecutionContext` whose stdout/
//! stderr can be an arbitrary in-memory `Stream` ([`crate::capture::CaptureBuffer`]), so a
//! hand-rolled builtin captures cleanly per call. This module is the "or an equivalent pure-Rust
//! set" the plan allows for exactly this situation.
//!
//! Each builtin implements common flags faithfully but not the GNU coreutils' full surface
//! (documented per-module); this mirrors eve's own just-bash backend, which is explicitly a
//! "simulated shell" rather than a byte-for-byte GNU coreutils reimplementation.

mod base64;
mod basename;
mod bounded_grep;
mod cat;
mod cp;
mod cut;
mod dirname;
mod env;
mod find;
mod grep;
mod head;
mod ln;
mod ls;
mod mkdir;
mod mv;
mod readlink;
mod realpath;
mod rm;
mod sed;
mod sort;
pub(crate) mod support;
mod tail;
mod test;
mod touch;
mod tr;
mod uniq;
mod wc;

use brush_core::ShellExtensions;
use brush_core::builtins::{self, Registration};

pub use support::JAIL_ROOT_VAR;

/// Registers managed coreutils and replaces brush's `test`/`[` filesystem evaluation with
/// capability-confined predicates. Pure test expressions retain brush's grammar/evaluator;
/// [`crate::interpreter`] separately overrides `cd` for jailing.
pub fn register<SE: ShellExtensions>(shell: &mut brush_core::Shell<SE>) {
    let entries: [(&str, Registration<SE>); 27] = [
        ("test", builtins::builtin::<test::TestCommand, SE>()),
        ("[", builtins::builtin::<test::TestCommand, SE>()),
        (
            "realpath",
            builtins::builtin::<realpath::RealpathCommand, SE>(),
        ),
        (
            "readlink",
            builtins::builtin::<readlink::ReadlinkCommand, SE>(),
        ),
        ("ln", builtins::builtin::<ln::LnCommand, SE>()),
        ("base64", builtins::builtin::<base64::Base64Command, SE>()),
        ("ls", builtins::builtin::<ls::LsCommand, SE>()),
        ("cat", builtins::builtin::<cat::CatCommand, SE>()),
        ("grep", builtins::builtin::<grep::GrepCommand, SE>()),
        (
            "__adam_bounded_grep",
            builtins::builtin::<bounded_grep::BoundedGrepCommand, SE>(),
        ),
        ("find", builtins::builtin::<find::FindCommand, SE>()),
        ("sed", builtins::builtin::<sed::SedCommand, SE>()),
        ("head", builtins::builtin::<head::HeadCommand, SE>()),
        ("tail", builtins::builtin::<tail::TailCommand, SE>()),
        ("wc", builtins::builtin::<wc::WcCommand, SE>()),
        ("mkdir", builtins::builtin::<mkdir::MkdirCommand, SE>()),
        ("rm", builtins::builtin::<rm::RmCommand, SE>()),
        ("cp", builtins::builtin::<cp::CpCommand, SE>()),
        ("mv", builtins::builtin::<mv::MvCommand, SE>()),
        ("touch", builtins::builtin::<touch::TouchCommand, SE>()),
        ("sort", builtins::builtin::<sort::SortCommand, SE>()),
        ("uniq", builtins::builtin::<uniq::UniqCommand, SE>()),
        ("tr", builtins::builtin::<tr::TrCommand, SE>()),
        ("cut", builtins::builtin::<cut::CutCommand, SE>()),
        (
            "basename",
            builtins::builtin::<basename::BasenameCommand, SE>(),
        ),
        (
            "dirname",
            builtins::builtin::<dirname::DirnameCommand, SE>(),
        ),
        ("env", builtins::builtin::<env::EnvCommand, SE>()),
    ];
    for (name, registration) in entries {
        shell.register_builtin(name, registration);
    }
}

/// The full list of coreutil names this module registers, for tests that assert on the
/// interpreter's advertised command surface.
pub const COREUTIL_NAMES: &[&str] = &[
    "ls", "cat", "grep", "find", "sed", "head", "tail", "wc", "mkdir", "rm", "cp", "mv", "touch",
    "sort", "uniq", "tr", "cut", "basename", "dirname", "env", "realpath", "readlink", "ln",
    "base64", "test", "[",
];
