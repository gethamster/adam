//! Keep brush's test grammar and pure predicates, resolving every filesystem predicate
//! through the same capability boundary as file I/O. Never rewrite operands to host paths.

use std::io::Write as _;
use std::path::Path;

use brush_core::{ExecutionResult, builtins};
use brush_parser::ast::{BinaryPredicate, TestExpr, UnaryPredicate};
use cap_primitives::fs::{AccessModes, AccessType, FollowSymlinks};
use cap_std::fs::Metadata;
#[cfg(unix)]
use cap_std::fs::{FileTypeExt as _, MetadataExt as _};
use clap::Parser;

use super::support::{jail_root, open_jail_dir};
use crate::jail::Jail;

#[derive(Parser)]
#[command(disable_help_flag = true, disable_version_flag = true)]
pub(crate) struct TestCommand {
    #[arg(allow_hyphen_values = true)]
    args: Vec<String>,
}

impl builtins::Command for TestCommand {
    type Error = brush_core::Error;

    fn new<I: IntoIterator<Item = String>>(args: I) -> Result<Self, clap::Error> {
        let (mut command, rest) = builtins::try_parse_known::<Self>(args)?;
        if let Some(rest) = rest {
            command.args.extend(rest);
        }
        Ok(command)
    }

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let args = if context.command_name == "[" {
            if self.args.last().is_none_or(|last| last != "]") {
                writeln!(context.stderr(), "[: missing ']'")?;
                return Ok(ExecutionResult::new(2));
            }
            &self.args[..self.args.len() - 1]
        } else {
            &self.args
        };
        let expression = brush_parser::test_command::parse(args)
            .map_err(brush_core::ErrorKind::TestCommandParseError)?;
        let root_path = jail_root(context.shell)?;
        let jail = Jail {
            dir: open_jail_dir(&root_path)?,
            root_path,
        };
        let cwd = context.shell.working_dir().to_path_buf();
        let result = eval_file_tests(&expression, &jail, &cwd, context.shell, &context.params)?;
        Ok(ExecutionResult::new(u8::from(!result)))
    }
}

fn eval_file_tests<SE: brush_core::ShellExtensions>(
    expression: &TestExpr,
    jail: &Jail,
    cwd: &Path,
    shell: &mut brush_core::Shell<SE>,
    params: &brush_core::ExecutionParameters,
) -> Result<bool, brush_core::Error> {
    match expression {
        TestExpr::And(left, right) => Ok(eval_file_tests(left, jail, cwd, shell, params)?
            && eval_file_tests(right, jail, cwd, shell, params)?),
        TestExpr::Or(left, right) => Ok(eval_file_tests(left, jail, cwd, shell, params)?
            || eval_file_tests(right, jail, cwd, shell, params)?),
        TestExpr::Not(child) => Ok(!eval_file_tests(child, jail, cwd, shell, params)?),
        TestExpr::Parenthesized(child) => eval_file_tests(child, jail, cwd, shell, params),
        TestExpr::UnaryTest(operator, operand) => {
            match unary_file_test(operator, operand, jail, cwd) {
                Some(result) => Ok(result),
                None => brush_core::tests::eval_expr(expression, shell, params),
            }
        }
        TestExpr::BinaryTest(operator, left, right) => {
            match binary_file_test(operator, left, right, jail, cwd) {
                Some(result) => Ok(result),
                None => brush_core::tests::eval_expr(expression, shell, params),
            }
        }
        TestExpr::False | TestExpr::Literal(_) => {
            brush_core::tests::eval_expr(expression, shell, params)
        }
    }
}

fn metadata(jail: &Jail, cwd: &Path, operand: &str) -> Option<Metadata> {
    let path = jail.canonical_relative_from(cwd, operand).ok()?;
    jail.dir.metadata(nonempty(&path)).ok()
}

fn nonempty(path: &Path) -> &Path {
    if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    }
}

fn unary_file_test(
    operator: &UnaryPredicate,
    operand: &str,
    jail: &Jail,
    cwd: &Path,
) -> Option<bool> {
    use UnaryPredicate as U;
    match operator {
        U::FileExists => Some(metadata(jail, cwd, operand).is_some()),
        U::FileExistsAndIsDir => Some(metadata(jail, cwd, operand).is_some_and(|m| m.is_dir())),
        U::FileExistsAndIsRegularFile => {
            Some(metadata(jail, cwd, operand).is_some_and(|m| m.is_file()))
        }
        U::FileExistsAndIsNotZeroLength => {
            Some(metadata(jail, cwd, operand).is_some_and(|m| m.len() > 0))
        }
        U::FileExistsAndIsSymlink => Some(
            jail.link_operand_from(cwd, operand)
                .ok()
                .and_then(|path| jail.dir.symlink_metadata(path).ok())
                .is_some_and(|m| m.file_type().is_symlink()),
        ),
        U::FileExistsAndIsReadable | U::FileExistsAndIsWritable | U::FileExistsAndIsExecutable => {
            Some(access(jail, cwd, operand, operator))
        }
        U::FileExistsAndModifiedSinceLastRead => Some(
            metadata(jail, cwd, operand)
                .and_then(|m| m.modified().ok().zip(m.accessed().ok()))
                .is_some_and(|(modified, accessed)| modified > accessed),
        ),
        U::FileExistsAndIsBlockSpecialFile
        | U::FileExistsAndIsCharSpecialFile
        | U::FileExistsAndIsSetgid
        | U::FileExistsAndHasStickyBit
        | U::FileExistsAndIsFifo
        | U::FileExistsAndIsSetuid
        | U::FileExistsAndOwnedByEffectiveGroupId
        | U::FileExistsAndOwnedByEffectiveUserId
        | U::FileExistsAndIsSocket => {
            Some(metadata(jail, cwd, operand).is_some_and(|m| unix_metadata_test(operator, &m)))
        }
        U::FdIsOpenTerminal
        | U::ShellOptionEnabled
        | U::ShellVariableIsSetAndAssigned
        | U::ShellVariableIsSetAndNameRef
        | U::StringHasZeroLength
        | U::StringHasNonZeroLength => None,
    }
}

#[cfg(unix)]
fn unix_metadata_test(operator: &UnaryPredicate, metadata: &Metadata) -> bool {
    use UnaryPredicate as U;
    match operator {
        U::FileExistsAndIsBlockSpecialFile => metadata.file_type().is_block_device(),
        U::FileExistsAndIsCharSpecialFile => metadata.file_type().is_char_device(),
        U::FileExistsAndIsFifo => metadata.file_type().is_fifo(),
        U::FileExistsAndIsSocket => metadata.file_type().is_socket(),
        U::FileExistsAndIsSetuid => metadata.mode() & 0o4000 != 0,
        U::FileExistsAndIsSetgid => metadata.mode() & 0o2000 != 0,
        U::FileExistsAndHasStickyBit => metadata.mode() & 0o1000 != 0,
        U::FileExistsAndOwnedByEffectiveUserId => {
            // SAFETY: geteuid has no arguments, pointers, or preconditions and only reads identity.
            metadata.uid() == unsafe { libc::geteuid() }
        }
        U::FileExistsAndOwnedByEffectiveGroupId => {
            // SAFETY: getegid has no arguments, pointers, or preconditions and only reads identity.
            metadata.gid() == unsafe { libc::getegid() }
        }
        _ => false,
    }
}

#[cfg(not(unix))]
fn unix_metadata_test(_operator: &UnaryPredicate, _metadata: &Metadata) -> bool {
    false
}

fn access(jail: &Jail, cwd: &Path, operand: &str, operator: &UnaryPredicate) -> bool {
    let Ok(path) = jail.canonical_relative_from(cwd, operand) else {
        return false;
    };
    let path = nonempty(&path);
    let Ok(before) = jail.dir.symlink_metadata(path) else {
        return false;
    };
    if before.file_type().is_symlink() {
        return false;
    }
    let Ok(root) = jail.dir.try_clone() else {
        return false;
    };
    let modes = AccessModes {
        readable: matches!(operator, UnaryPredicate::FileExistsAndIsReadable),
        writable: matches!(operator, UnaryPredicate::FileExistsAndIsWritable),
        executable: matches!(operator, UnaryPredicate::FileExistsAndIsExecutable),
    };
    // The public confined helper resolves parents; No prevents a concurrently substituted
    // final link from revealing host permissions. This is observational, never I/O authority.
    if cap_primitives::fs::access(
        &root.into_std_file(),
        path,
        AccessType::Access(modes),
        FollowSymlinks::No,
    )
    .is_err()
    {
        return false;
    }
    jail.dir
        .symlink_metadata(path)
        .is_ok_and(|after| !after.file_type().is_symlink() && same_snapshot(&before, &after))
}

#[cfg(unix)]
fn same_snapshot(before: &Metadata, after: &Metadata) -> bool {
    (
        before.dev(),
        before.ino(),
        before.mode(),
        before.uid(),
        before.gid(),
        before.ctime(),
        before.ctime_nsec(),
    ) == (
        after.dev(),
        after.ino(),
        after.mode(),
        after.uid(),
        after.gid(),
        after.ctime(),
        after.ctime_nsec(),
    )
}

#[cfg(not(unix))]
fn same_snapshot(before: &Metadata, after: &Metadata) -> bool {
    before.file_type() == after.file_type()
        && before.len() == after.len()
        && before.modified().ok() == after.modified().ok()
}

fn binary_file_test(
    operator: &BinaryPredicate,
    left: &str,
    right: &str,
    jail: &Jail,
    cwd: &Path,
) -> Option<bool> {
    use BinaryPredicate as B;
    match operator {
        B::FilesReferToSameDeviceAndInodeNumbers => Some(
            access(jail, cwd, left, &UnaryPredicate::FileExistsAndIsReadable)
                && access(jail, cwd, right, &UnaryPredicate::FileExistsAndIsReadable)
                && same_file(metadata(jail, cwd, left), metadata(jail, cwd, right)),
        ),
        B::LeftFileIsNewerOrExistsWhenRightDoesNot => Some(compare_times(
            metadata(jail, cwd, left),
            metadata(jail, cwd, right),
        )),
        B::LeftFileIsOlderOrDoesNotExistWhenRightDoes => Some(compare_times(
            metadata(jail, cwd, right),
            metadata(jail, cwd, left),
        )),
        B::StringExactlyMatchesPattern
        | B::StringDoesNotExactlyMatchPattern
        | B::StringMatchesRegex
        | B::StringExactlyMatchesString
        | B::StringDoesNotExactlyMatchString
        | B::StringContainsSubstring
        | B::LeftSortsBeforeRight
        | B::LeftSortsAfterRight
        | B::ArithmeticEqualTo
        | B::ArithmeticNotEqualTo
        | B::ArithmeticLessThan
        | B::ArithmeticLessThanOrEqualTo
        | B::ArithmeticGreaterThan
        | B::ArithmeticGreaterThanOrEqualTo => None,
    }
}

fn compare_times(left: Option<Metadata>, right: Option<Metadata>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left
            .modified()
            .ok()
            .zip(right.modified().ok())
            .is_some_and(|(left, right)| left > right),
        (Some(_), None) => true,
        _ => false,
    }
}

#[cfg(unix)]
fn same_file(left: Option<Metadata>, right: Option<Metadata>) -> bool {
    left.zip(right)
        .is_some_and(|(left, right)| (left.dev(), left.ino()) == (right.dev(), right.ino()))
}

#[cfg(not(unix))]
fn same_file(_left: Option<Metadata>, _right: Option<Metadata>) -> bool {
    false
}
