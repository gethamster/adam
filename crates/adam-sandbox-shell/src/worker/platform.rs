//! Operating-system confinement for the single-threaded shell worker bootstrap.

use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Constructs the worker launch command, clearing inherited process environment.
///
/// The caller must use pipes for standard I/O and must not add inherited descriptors.
/// The executable must be outside the writable session directory.
///
/// # Errors
/// Returns an error if paths are invalid or the host has no supported sandbox.
pub fn launch(program: &Path, args: &[String], root: &Path) -> io::Result<Command> {
    let root = session_root(root)?;
    let program = program.canonicalize()?;
    if program.starts_with(&root) {
        return Err(io::Error::other(
            "shell worker executable is inside its writable workspace",
        ));
    }
    #[cfg(target_os = "macos")]
    let mut command = {
        let mut command = Command::new("/usr/bin/sandbox-exec");
        command
            .arg("-p")
            .arg(macos_profile(&program, &root)?)
            .arg(&program);
        command
    };
    #[cfg(target_os = "linux")]
    let mut command = Command::new(&program);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "shell worker isolation requires Linux or macOS",
    ));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        command.args(args).env_clear().current_dir(root);
        Ok(command)
    }
}

/// Confines this worker before starting Tokio or accepting untrusted commands.
///
/// Call exactly once in the newly executed, single-threaded worker. Descriptors
/// above stderr are closed. Failure is terminal: the caller must exit, never run
/// the interpreter after an error. `linux_root` is a parent-owned empty directory
/// outside the session, retained by the parent until this worker exits.
///
/// # Errors
/// Returns an error if any isolation primitive is unavailable or cannot be verified.
pub fn confine(root: &Path, linux_root: &Path) -> io::Result<PathBuf> {
    let root = session_root(root)?;
    #[cfg(target_os = "linux")]
    {
        linux_confine(&root, linux_root)
    }
    #[cfg(target_os = "macos")]
    {
        let _ = linux_root;
        close_descriptors()?;
        // Probe the effective policy, rather than trusting an environment marker.
        // The root directory itself is readable because dyld needs it during exec.
        // Its descendants receive no implicit read permission.
        for path in ["/private/etc/passwd", "/etc/passwd"] {
            if std::fs::File::open(path).is_ok() {
                return Err(io::Error::other(
                    "shell worker filesystem sandbox is not active",
                ));
            }
        }
        if std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).is_ok() {
            return Err(io::Error::other(
                "shell worker network sandbox is not active",
            ));
        }
        std::env::set_current_dir(&root)
            .map_err(|error| io::Error::other(format!("entering workspace: {error}")))?;
        Ok(root)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (root, linux_root);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "shell worker isolation requires Linux or macOS",
        ))
    }
}

fn session_root(root: &Path) -> io::Result<PathBuf> {
    let root = root.canonicalize()?;
    if root.parent().is_none() || !root.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "shell worker requires a dedicated workspace directory",
        ));
    }
    Ok(root)
}

#[cfg(target_os = "macos")]
fn macos_profile(program: &Path, root: &Path) -> io::Result<String> {
    fn quoted(path: &Path) -> io::Result<String> {
        let path = path.to_str().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "sandbox path is not UTF-8")
        })?;
        Ok(format!(
            "\"{}\"",
            path.replace('\\', "\\\\").replace('"', "\\\"")
        ))
    }
    let ancestors = program
        .ancestors()
        .skip(1)
        .chain(root.ancestors().skip(1))
        .map(|path| quoted(path).map(|path| format!("(literal {path})")))
        .collect::<io::Result<Vec<_>>>()?
        .join(" ");
    let program = quoted(program)?;
    let root = quoted(root)?;
    Ok(format!(
        r#"(version 1)
(deny default)
(allow process-exec (literal {program}))
(allow process-info* (target self))
(allow sysctl-read)
(allow file-read-metadata {ancestors})
(allow file-read* (literal "/") (literal {program})
    (subpath "/System/Library") (subpath "/usr/lib")
    (literal "/dev/null") (literal "/dev/random") (literal "/dev/urandom"))
(allow file-read* file-write* (subpath {root}))
(allow file-write-data (literal "/dev/null"))
"#
    ))
}

#[cfg(target_os = "macos")]
fn close_descriptors() -> io::Result<()> {
    // proc_pidinfo enumerates actual open descriptors, including any above a
    // lowered RLIMIT_NOFILE. There are no worker threads opening new descriptors.
    // SAFETY: pidinfo's null/zero query is documented to return the buffer size.
    let size = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDLISTFDS,
            0,
            std::ptr::null_mut(),
            0,
        )
    };
    if size <= 0 {
        return Err(io::Error::other(format!(
            "enumerating descriptor count: {}",
            io::Error::last_os_error()
        )));
    }
    let count = size as usize / std::mem::size_of::<libc::proc_fdinfo>() + 8;
    let mut entries = vec![
        libc::proc_fdinfo {
            proc_fd: 0,
            proc_fdtype: 0
        };
        count
    ];
    // SAFETY: the allocated buffer has exactly the supplied byte length and is
    // writable; no other thread can change the descriptor table during this call.
    let used = unsafe {
        libc::proc_pidinfo(
            libc::getpid(),
            libc::PROC_PIDLISTFDS,
            0,
            entries.as_mut_ptr().cast(),
            std::mem::size_of_val(entries.as_slice()) as i32,
        )
    };
    if used <= 0 || used as usize >= std::mem::size_of_val(entries.as_slice()) {
        return Err(io::Error::other(
            "could not enumerate shell worker descriptors",
        ));
    }
    for entry in entries
        .iter()
        .take(used as usize / std::mem::size_of::<libc::proc_fdinfo>())
    {
        if entry.proc_fd > 2 {
            // SAFETY: only this single-threaded worker owns the descriptor table.
            if unsafe { libc::close(entry.proc_fd) } != 0 {
                return Err(io::Error::other(format!(
                    "closing descriptor {}: {}",
                    entry.proc_fd,
                    io::Error::last_os_error()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn linux_confine(root: &Path, linux_root: &Path) -> io::Result<PathBuf> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    fn path_cstring(path: &Path) -> io::Result<CString> {
        CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in sandbox path"))
    }
    fn check(result: libc::c_int, operation: &str) -> io::Result<()> {
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "{operation}: {}",
                io::Error::last_os_error()
            )))
        }
    }
    fn mount(
        source: Option<&Path>,
        target: &Path,
        kind: Option<&std::ffi::CStr>,
        flags: libc::c_ulong,
    ) -> io::Result<()> {
        let source = source.map(path_cstring).transpose()?;
        let target = path_cstring(target)?;
        // SAFETY: each pointer is null or a live NUL-terminated string for mount.
        check(
            unsafe {
                libc::mount(
                    source.as_ref().map_or(std::ptr::null(), |p| p.as_ptr()),
                    target.as_ptr(),
                    kind.map_or(std::ptr::null(), |p| p.as_ptr()),
                    flags,
                    std::ptr::null(),
                )
            },
            "mounting shell worker filesystem",
        )
    }
    let linux_root = linux_root.canonicalize()?;
    if !linux_root.is_dir()
        || linux_root.starts_with(root)
        || root.starts_with(&linux_root)
        || std::fs::read_dir(&linux_root)?.next().is_some()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "shell worker mount root must be an empty separate directory",
        ));
    }
    let null_metadata = std::fs::metadata("/dev/null")?;
    if !null_metadata.file_type().is_char_device()
        || libc::major(null_metadata.rdev()) != 1
        || libc::minor(null_metadata.rdev()) != 3
    {
        return Err(io::Error::other(
            "host /dev/null is not the null character device",
        ));
    }
    // SAFETY: IDs are read without pointers; unshare affects only this fresh,
    // single-threaded worker and every failure aborts its bootstrap.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    check(
        unsafe { libc::unshare(libc::CLONE_NEWUSER) },
        "creating shell worker user namespace",
    )?;
    std::fs::write("/proc/self/setgroups", "deny")?;
    std::fs::write("/proc/self/uid_map", format!("0 {uid} 1\n"))?;
    std::fs::write("/proc/self/gid_map", format!("0 {gid} 1\n"))?;
    // SAFETY: no memory pointers, and the worker has no other threads.
    check(
        unsafe { libc::unshare(libc::CLONE_NEWNS | libc::CLONE_NEWNET | libc::CLONE_NEWIPC) },
        "creating shell worker mount/network/IPC namespaces",
    )?;
    mount(None, Path::new("/"), None, libc::MS_REC | libc::MS_PRIVATE)?;
    let restrictions = libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC;
    mount(None, &linux_root, Some(c"tmpfs"), restrictions)?;
    // Preserve the physical cwd contract. Expose /workspace as an additional
    // alias only when it would not hide the physical root; managed file APIs
    // translate /workspace themselves. No host ancestors are mounted.
    let physical_alias = linux_root.join(root.strip_prefix("/").map_err(io::Error::other)?);
    let workspace_alias = linux_root.join("workspace");
    let mut targets = vec![&physical_alias];
    if !physical_alias.starts_with(&workspace_alias) {
        targets.push(&workspace_alias);
    }
    for target in targets {
        std::fs::create_dir_all(target)?;
        mount(Some(root), target, None, libc::MS_BIND)?;
        mount(
            None,
            target,
            None,
            // Keep X_OK permission checks meaningful. The syscall filter below
            // blocks execve and execveat regardless of a file's execute bits.
            libc::MS_BIND | libc::MS_REMOUNT | libc::MS_NOSUID | libc::MS_NODEV,
        )?;
    }
    // Bind only the verified null device, not the host device directory. This
    // separate mount must allow device I/O despite the surrounding NODEV root.
    let null_target = linux_root.join("dev/null");
    std::fs::create_dir_all(linux_root.join("dev"))?;
    std::fs::File::create(&null_target)?;
    mount(
        Some(Path::new("/dev/null")),
        &null_target,
        None,
        libc::MS_BIND,
    )?;
    mount(
        None,
        &null_target,
        None,
        libc::MS_BIND | libc::MS_REMOUNT | libc::MS_NOSUID | libc::MS_NOEXEC,
    )?;
    // Only session files remain writable; synthetic ancestors must
    // not accept files outside the workspace. This remount is not recursive.
    mount(
        None,
        &linux_root,
        None,
        libc::MS_REMOUNT | libc::MS_RDONLY | restrictions,
    )?;
    // Close capabilities into the original filesystem before entering the new
    // root. No /proc, other devices, runtime binaries, or host libraries are mounted.
    // SAFETY: syscall arguments are scalar values; a failure is terminal.
    check(
        unsafe { libc::syscall(libc::SYS_close_range, 3u32, u32::MAX, 0u32) as i32 },
        "closing shell worker descriptors",
    )?;
    let new_root = path_cstring(&linux_root)?;
    // SAFETY: new_root is a live NUL-terminated path, and no other threads exist.
    check(
        unsafe { libc::chroot(new_root.as_ptr()) },
        "entering shell worker filesystem",
    )?;
    std::env::set_current_dir(root)?;
    drop_linux_privileges()?;
    Ok(root.to_path_buf())
}

#[cfg(target_os = "linux")]
fn drop_linux_privileges() -> io::Result<()> {
    fn check(result: libc::c_int, operation: &str) -> io::Result<()> {
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "{operation}: {}",
                io::Error::last_os_error()
            )))
        }
    }
    // SAFETY: prctl arguments below are scalar constants, with no user pointers.
    check(
        unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) },
        "disabling shell worker privilege gain",
    )?;
    let securebits = libc::SECBIT_NOROOT
        | libc::SECBIT_NOROOT_LOCKED
        | libc::SECBIT_NO_SETUID_FIXUP
        | libc::SECBIT_NO_SETUID_FIXUP_LOCKED
        | libc::SECBIT_NO_CAP_AMBIENT_RAISE
        | libc::SECBIT_NO_CAP_AMBIENT_RAISE_LOCKED;
    // SAFETY: prctl arguments are scalar constants, with no user pointers.
    check(
        unsafe { libc::prctl(libc::PR_SET_SECUREBITS, securebits, 0, 0, 0) },
        "locking shell worker securebits",
    )?;
    // Discover the supported capability range rather than assuming today's last cap.
    for capability in 0..1024 {
        // SAFETY: PR_CAPBSET_READ accepts the scalar capability number.
        let present = unsafe { libc::prctl(libc::PR_CAPBSET_READ, capability, 0, 0, 0) };
        if present < 0 {
            if io::Error::last_os_error().raw_os_error() == Some(libc::EINVAL) {
                break;
            }
            return Err(io::Error::last_os_error());
        }
        // SAFETY: PR_CAPBSET_DROP accepts the scalar capability number.
        check(
            unsafe { libc::prctl(libc::PR_CAPBSET_DROP, capability, 0, 0, 0) },
            "dropping shell worker capability bounding set",
        )?;
    }
    #[repr(C)]
    struct Header {
        version: u32,
        pid: i32,
    }
    #[derive(Clone, Copy)]
    #[repr(C)]
    struct Data {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }
    let header = Header {
        version: 0x2008_0522,
        pid: 0,
    }; // Linux capability ABI v3.
    let data = [Data {
        effective: 0,
        permitted: 0,
        inheritable: 0,
    }; 2];
    // SAFETY: capset reads the v3 header and its two initialized data records.
    check(
        unsafe { libc::syscall(libc::SYS_capset, &header, data.as_ptr()) as i32 },
        "dropping shell worker capabilities",
    )?;
    linux_syscall_filter()
}

#[cfg(target_os = "linux")]
fn linux_syscall_filter() -> io::Result<()> {
    #[cfg(target_arch = "x86_64")]
    const ARCH: u32 = 0xc000_003e;
    #[cfg(target_arch = "aarch64")]
    const ARCH: u32 = 0xc000_00b7;
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    return Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "unsupported Linux shell worker syscall architecture",
    ));
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    {
        fn statement(code: u16, k: u32) -> libc::sock_filter {
            libc::sock_filter {
                code,
                jt: 0,
                jf: 0,
                k,
            }
        }
        fn jump(k: u32, jt: u8, jf: u8) -> libc::sock_filter {
            libc::sock_filter {
                code: 0x15,
                jt,
                jf,
                k,
            }
        }
        const DENY: u32 = 0x0005_0000 | libc::EPERM as u32;
        let mut filters = vec![
            statement(0x20, 4),
            jump(ARCH, 1, 0),
            statement(0x06, 0x8000_0000),
            statement(0x20, 0),
        ];
        // Reject x32 syscall numbers on x86_64 as well: their architecture tag
        // is identical, but their syscall numbers bypass a plain deny list.
        #[cfg(target_arch = "x86_64")]
        {
            filters.push(libc::sock_filter {
                code: 0x45,
                jt: 0,
                jf: 1,
                k: 0x4000_0000,
            });
            filters.push(statement(0x06, DENY));
        }
        // There is no PID namespace: explicitly prevent signals and memory/FD
        // access to host peers sharing this UID, and all native program execution.
        for syscall in [
            libc::SYS_kill,
            libc::SYS_tkill,
            libc::SYS_rt_sigqueueinfo,
            libc::SYS_rt_tgsigqueueinfo,
            libc::SYS_pidfd_send_signal,
            libc::SYS_pidfd_getfd,
            libc::SYS_ptrace,
            libc::SYS_process_vm_readv,
            libc::SYS_process_vm_writev,
            libc::SYS_execve,
            libc::SYS_execveat,
            libc::SYS_process_madvise,
            libc::SYS_process_mrelease,
            libc::SYS_sched_setaffinity,
            libc::SYS_sched_setparam,
            libc::SYS_sched_setscheduler,
            libc::SYS_setpriority,
            libc::SYS_ioprio_set,
        ] {
            filters.push(jump(syscall as u32, 0, 1));
            filters.push(statement(0x06, DENY));
        }
        // prlimit64's target 0 means this process; a host PID is forbidden.
        filters.push(jump(libc::SYS_prlimit64 as u32, 0, 4));
        filters.push(statement(0x20, 16));
        filters.push(jump(0, 2, 0));
        // SAFETY: getpid has no arguments and returns this worker's PID.
        filters.push(jump(unsafe { libc::getpid() } as u32, 1, 0));
        filters.push(statement(0x06, DENY));
        // Restore the syscall number after examining prlimit64's first argument.
        filters.push(statement(0x20, 0));
        // tgkill is used by libc for this process's own thread signals. A worker
        // cannot use it to address the host parent or another process.
        filters.push(jump(libc::SYS_tgkill as u32, 0, 3));
        filters.push(statement(0x20, 16)); // seccomp_data.args[0], low pid_t bits.
        // SAFETY: getpid has no arguments and returns this worker's PID.
        filters.push(jump(unsafe { libc::getpid() } as u32, 1, 0));
        filters.push(statement(0x06, DENY));
        filters.push(statement(0x06, 0x7fff_0000));
        let program = libc::sock_fprog {
            len: filters.len() as u16,
            filter: filters.as_mut_ptr(),
        };
        // SAFETY: the kernel copies the valid filter array during this call.
        if unsafe { libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) } != 0 {
            return Err(io::Error::other(format!(
                "installing shell worker syscall filter: {}",
                io::Error::last_os_error()
            )));
        }
        Ok(())
    }
}
