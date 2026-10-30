//! One persistent interpreter in a separately confined, killable process.

pub(crate) mod client;
mod platform;
pub(crate) mod protocol;

use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};

use adam_definitions::sandbox::SandboxSpawnOptions;
use brush_core::openfiles::{OpenFile, Stream};

use crate::core::InterpreterCore;
use protocol::{Request, Response};

inventory::submit! {
    adam_sandbox::SandboxWorkerProvider { name: "shell", run: run_worker }
}

/// Entry point for the installed helper or an early host dispatcher. Never starts app services.
pub fn run_worker() -> i32 {
    match run() {
        Ok(()) => 0,
        Err(error) => {
            // Report startup failures through the bounded control channel. The host
            // drains stderr, so a diagnostic there alone would become an opaque EOF.
            let mut message = error.to_string();
            message.truncate(message.floor_char_boundary(4096));
            let _ = protocol::write(&mut io::stdout().lock(), &Response::Error { message });
            1
        }
    }
}

fn run() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let input = io::stdin();
    let mut input = input.lock();
    let Request::Initialize {
        version,
        parent_pid,
        root,
        linux_root,
        env,
    } = protocol::read(&mut input)?
    else {
        return Err("shell worker initialization required".into());
    };
    if version != protocol::VERSION {
        return Err("unsupported shell worker protocol".into());
    }
    if unsafe { libc::getppid() } as u32 != parent_pid {
        return Err("shell parent exited before startup".into());
    }
    // This happens before Tokio or any interpreter code can create threads or execute input.
    let root = platform::confine(&root, &linux_root)?;
    // The Linux death signal is also set by the launcher. This independent watchdog
    // covers macOS and the race where a parent exits before worker initialization.
    std::thread::spawn(move || {
        loop {
            if unsafe { libc::getppid() } as u32 != parent_pid {
                // SAFETY: the parent is gone; _exit terminates all worker threads without
                // acquiring interpreter/output locks that a CPU-bound script may hold.
                unsafe {
                    libc::_exit(125);
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
    });
    // Coprocess reads are synchronous: their producer must be able to run while
    // the command thread is blocked reading the pipe.
    let runtime = command_runtime()?;
    let mut interpreter = runtime.block_on(InterpreterCore::new(&root, &env))?;
    drop(runtime);
    {
        let output = Arc::new(Mutex::new(io::stdout()));
        protocol::write(
            &mut *output.lock().map_err(|_| "shell IPC poisoned")?,
            &Response::Ready { version },
        )?;
        loop {
            let request: Request = match protocol::read(&mut input) {
                Ok(request) => request,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            let Request::Begin {
                cmd,
                args,
                cwd,
                env,
            } = request
            else {
                return Err("shell worker command required".into());
            };
            let mut stdin = Vec::new();
            loop {
                match protocol::read(&mut input)? {
                    Request::Input { data } => stdin.extend_from_slice(&data),
                    Request::Execute => break,
                    _ => return Err("invalid shell input sequence".into()),
                }
            }
            let options = SandboxSpawnOptions {
                cmd,
                args,
                cwd,
                env,
                stdin: Some(stdin.into()),
                ..Default::default()
            };
            let stdout = OpenFile::Stream(Box::new(Output {
                writer: output.clone(),
                stderr: false,
            }));
            let stderr = OpenFile::Stream(Box::new(Output {
                writer: output.clone(),
                stderr: true,
            }));
            let runtime = command_runtime()?;
            let result = runtime.block_on(async {
                let result = interpreter.execute(options, stdout, stderr).await;
                let jobs = interpreter.finish_jobs().await;
                // brush subshells may drop handles to nested asynchronous jobs. Tokio
                // still owns those tasks, so drain the entire command's task tree.
                // This runtime has no other asynchronous services. All command work
                // and output must finish before Complete permits another command.
                // A busy or blocked task remains killable by the parent deadline.
                while tokio::runtime::Handle::current()
                    .metrics()
                    .num_alive_tasks()
                    != 0
                {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                result.and_then(|code| jobs.map(|()| code))
            });
            // Dropping the command runtime also joins every blocking-pool task.
            // Unlike an async task count, this covers detached blocking work.
            // Never acknowledge a command while a previous task can still write.
            drop(runtime);
            let response = match result {
                Ok(code) => Response::Complete { code },
                Err(error) => {
                    protocol::write(
                        &mut *output.lock().map_err(|_| "shell IPC poisoned")?,
                        &Response::Output {
                            stderr: true,
                            data: format!("{error}\n").into_bytes(),
                        },
                    )?;
                    Response::Complete { code: 1 }
                }
            };
            protocol::write(
                &mut *output.lock().map_err(|_| "shell IPC poisoned")?,
                &response,
            )?;
        }
    }
}

fn command_runtime() -> io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
}

#[derive(Clone)]
struct Output {
    writer: Arc<Mutex<io::Stdout>>,
    stderr: bool,
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut output = self
            .writer
            .lock()
            .map_err(|_| io::Error::other("shell IPC poisoned"))?;
        for chunk in bytes.chunks(protocol::CHUNK) {
            protocol::write(
                &mut *output,
                &Response::Output {
                    stderr: self.stderr,
                    data: chunk.to_vec(),
                },
            )?;
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.writer
            .lock()
            .map_err(|_| io::Error::other("shell IPC poisoned"))?
            .flush()
    }
}
impl Read for Output {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Ok(0)
    }
}
impl Stream for Output {
    fn clone_box(&self) -> Box<dyn Stream> {
        Box::new(self.clone())
    }
    #[cfg(unix)]
    fn try_clone_to_owned(&self) -> Result<std::os::fd::OwnedFd, brush_core::error::Error> {
        brush_core::error::unimp("shell output does not expose its control descriptor")
    }
    #[cfg(unix)]
    fn try_borrow_as_fd(&self) -> Result<std::os::fd::BorrowedFd<'_>, brush_core::error::Error> {
        brush_core::error::unimp("shell output does not expose its control descriptor")
    }
}
