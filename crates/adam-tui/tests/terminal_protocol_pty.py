"""Run the explicit Adam host-stream probe on fresh Unix PTYs.

Usage: python3 crates/adam-tui/tests/terminal_protocol_pty.py TEST_BINARY OUTPUT_DIR
The binary is the adam-tui library test executable from cargo test --no-run.
Only synthetic terminal input is sent. No running terminal or model is used.
"""

import hashlib
import json
import os
from pathlib import Path
import pty
import select
import signal
import sys
import time


def run_case(binary, output, name, raw):
    pid, fd = pty.fork()
    if pid == 0:
        os.execve(str(binary), [str(binary), "--exact",
                  "stream_format::tests::upstream_terminal_editing_host_event_probe",
                  "--nocapture", "--test-threads=1"], {
                      "PATH": "/usr/bin:/bin", "TERM": "xterm-256color",
                      "ADAM_TUI_TERMINAL_EDITING_PROBE": "1",
                      "LLVM_PROFILE_FILE": str(output / (name + "-%p-%m.profraw")),
                  })
    data, sent, status = b"", False, None
    deadline = time.monotonic() + 6
    try:
        while time.monotonic() < deadline:
            if select.select([fd], [], [], 0.05)[0]:
                try:
                    data += os.read(fd, 65536)
                except OSError:
                    pass
            if b"ADAM_PTY_READY" in data and not sent:
                os.write(fd, raw)
                sent = True
            found, child_status = os.waitpid(pid, os.WNOHANG)
            if found:
                status = child_status
                break
    finally:
        timed_out = status is None
        if timed_out:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                _, status = os.waitpid(pid, 0)
            except ChildProcessError:
                pass
        while select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError:
                break
            if not chunk:
                break
            data += chunk
        os.close(fd)
    (output / (name + ".log")).write_bytes(data)
    return {"case": name, "rawHex": raw.hex(), "inputSent": sent,
            "timedOut": timed_out, "exitCode": os.waitstatus_to_exitcode(status),
            "edited": b'ADAM_PTY_EDIT "one "' in data,
            "logSha256": hashlib.sha256(data).hexdigest()}


if __name__ == "__main__":
    def abort(signum, _frame):
        raise TimeoutError(f"PTY fixture interrupted by signal {signum}")

    # Interruptions unwind run_case's finally block, which kills and reaps its child.
    # Bound the complete parent as well as each six-second child fixture.
    signal.signal(signal.SIGALRM, abort)
    signal.signal(signal.SIGTERM, abort)
    signal.alarm(40)
    binary = Path(sys.argv[1]).resolve(strict=True)
    output = Path(sys.argv[2]).resolve()
    output.mkdir(mode=0o700)
    binary_hash = hashlib.sha256(binary.read_bytes()).hexdigest()
    results = [run_case(binary, output, name, raw) for name, raw in [
        ("esc-del", b"\x1b\x7f"), ("esc-bs", b"\x1b\x08"),
        ("kitty-del", b"\x1b[127;3u"), ("kitty-bs", b"\x1b[8;3u"),
        ("xterm-del", b"\x1b[27;3;127~"), ("xterm-bs", b"\x1b[27;3;8~"),
    ]]
    assert hashlib.sha256(binary.read_bytes()).hexdigest() == binary_hash
    (output / "result.json").write_text(json.dumps({
        "binary": str(binary), "binarySha256": binary_hash,
        "platform": sys.platform, "cases": results,
    }, indent=2) + "\n")
    assert all(r["inputSent"] and not r["timedOut"] and r["exitCode"] == 0
               and r["edited"] for r in results), results
    print("All six terminal forms delete the previous word through Adam's host stream.")
