"""Trusted private Git preparation. This program never discovers shared Git metadata."""
import hashlib
import json
import os
import stat
import subprocess
import sys

MAX_FILES = 10000
MAX_BLOB = 25 * 1024 * 1024
MAX_BYTES = 50 * 1024 * 1024
MAX_METADATA = 200 * 1024 * 1024


def trusted(path):
    actual = os.path.realpath(path)
    if not actual.startswith("/") or actual == "/workspace" or actual.startswith("/workspace/"):
        raise ValueError("tool path")
    item = actual
    while True:
        info = os.stat(item)
        if info.st_uid != 0 or info.st_mode & 0o022:
            raise ValueError("tool ownership")
        if item == actual and not stat.S_ISREG(info.st_mode):
            raise ValueError("tool type")
        parent = os.path.dirname(item)
        if parent == item:
            break
        item = parent
    if not os.access(actual, os.X_OK):
        raise ValueError("tool executable")
    return actual


def initialize(root):
    parent, name = os.path.split(root)
    if not name.startswith("checkout-") or not name[9:] or "/" in name:
        raise ValueError("private directory")
    parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.mkdir(name, mode=0o700, dir_fd=parent_fd)
        root_fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
        try:
            for directory in ("home", "config", "template", "files"):
                os.mkdir(directory, mode=0o700, dir_fd=root_fd)
            os.fsync(root_fd)
        finally:
            os.close(root_fd)
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)
    for path in ("/bin/bash", "/bin/rm", "/bin/cat", "/usr/bin/python3", "/usr/bin/git"):
        trusted(path)
    git = trusted("/usr/bin/git")
    execution = subprocess.check_output([git, "--exec-path"], cwd=root).decode().strip()
    # These are the only external Git helpers needed by this fixed HTTPS fetch path.
    for helper in ("git-remote-https", "git-index-pack", "git-unpack-objects"):
        trusted(os.path.join(execution, helper))
    initialize_environment = dict(os.environ)
    for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_OBJECT_DIRECTORY", "GIT_INDEX_FILE"):
        initialize_environment.pop(key, None)
    subprocess.run(
        [git, "init", "--quiet", "--bare", "--object-format=sha1", "--template=" + root + "/template", root + "/metadata"],
        cwd=root,
        env=initialize_environment,
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return {"gitExecPath": execution}


def git(root, *args):
    return subprocess.check_output(
        ["/usr/bin/git", "--git-dir=" + root + "/metadata", *args],
        cwd=root,
        stderr=subprocess.DEVNULL,
    )


def safe_components(raw):
    path = raw.decode("utf-8", errors="strict")
    parts = path.split("/")
    if len(raw) > 4096 or any(not p or p in (".", "..") or p.lower() == ".git" for p in parts):
        raise ValueError("tree path")
    if any("\x00" in p or "\\" in p for p in parts):
        raise ValueError("tree path")
    return path, parts


def metadata_size(root):
    total = 0
    count = 0
    for directory, directories, files in os.walk(root + "/metadata", followlinks=False):
        for name in directories:
            if not stat.S_ISDIR(os.lstat(os.path.join(directory, name)).st_mode):
                raise ValueError("metadata directory")
        for name in files:
            info = os.lstat(os.path.join(directory, name))
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("metadata file")
            count += 1
            total += info.st_size
            if count > 30000 or total > MAX_METADATA:
                raise ValueError("metadata limit")
    return total


def metadata_digest(root):
    result = {}
    for directory, directories, files in os.walk(root + "/metadata", followlinks=False):
        for name in files:
            path = os.path.join(directory, name)
            relative = os.path.relpath(path, root + "/metadata")
            info = os.lstat(path)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("metadata type")
            digest = None
            if relative != "index":
                value = hashlib.sha256()
                with open(path, "rb") as source:
                    for data in iter(lambda: source.read(65536), b""):
                        value.update(data)
                digest = value.hexdigest()
            result[relative] = [digest, stat.S_IMODE(info.st_mode)]
    return hashlib.sha256(json.dumps(result, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def stage(root, expected):
    metadata_size(root)
    sha = git(root, "rev-parse", "--verify", "refs/adam/checkout^{commit}").decode().strip()
    if len(sha) != 40 or any(c not in "0123456789abcdef" for c in sha):
        raise ValueError("commit identity")
    if expected is not None and sha != expected.lower():
        raise ValueError("unexpected commit")
    tree = git(root, "ls-tree", "-rz", "--full-tree", sha)
    if len(tree) > 2 * 1024 * 1024:
        raise ValueError("tree limit")
    entries = tree.split(b"\0")
    if entries[-1] != b"" or len(entries) > MAX_FILES + 1:
        raise ValueError("tree count")
    manifest = []
    total = 0
    seen = set()
    files_fd = os.open(root + "/files", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for entry in entries[:-1]:
            descriptor, raw_path = entry.split(b"\t", 1)
            mode, kind, oid = descriptor.decode("ascii").split(" ")
            if mode not in ("100644", "100755") or kind != "blob":
                raise ValueError("unsupported tree mode")
            if len(oid) != 40 or any(c not in "0123456789abcdef" for c in oid):
                raise ValueError("blob identity")
            path, parts = safe_components(raw_path)
            if path in seen:
                raise ValueError("duplicate tree path")
            seen.add(path)
            size = int(git(root, "cat-file", "-s", oid).strip())
            total += size
            if size < 0 or size > MAX_BLOB or total > MAX_BYTES:
                raise ValueError("blob limit")
            data = git(root, "cat-file", "blob", oid)
            if len(data) != size or hashlib.sha1(b"blob " + str(size).encode() + b"\0" + data).hexdigest() != oid:
                raise ValueError("blob changed")
            directory = os.dup(files_fd)
            try:
                for part in parts[:-1]:
                    try:
                        os.mkdir(part, mode=0o700, dir_fd=directory)
                    except FileExistsError:
                        pass
                    child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                    os.close(directory)
                    directory = child
                fd = os.open(parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
                with os.fdopen(fd, "wb") as output:
                    output.write(data)
                    output.flush()
                    os.fchmod(output.fileno(), 0o755 if mode == "100755" else 0o644)
                    os.fsync(output.fileno())
                os.fsync(directory)
            finally:
                os.close(directory)
            manifest.append({"path": path, "mode": mode, "oid": oid, "size": size})
        os.fsync(files_fd)
    finally:
        os.close(files_fd)
    # Build the exact target index without consulting or filtering shared worktree content.
    git(root, "read-tree", sha)
    git(root, "update-ref", "--no-deref", "HEAD", sha)
    git(root, "config", "core.bare", "false")
    result = {"sha": sha, "files": manifest, "bytes": total, "metadataBytes": metadata_size(root), "metadataDigest": metadata_digest(root)}
    encoded = json.dumps(result, separators=(",", ":")).encode()
    if len(encoded) > 2 * 1024 * 1024:
        raise ValueError("manifest limit")
    fd = os.open(root + "/target.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as output:
        output.write(encoded)
        output.flush()
        os.fsync(output.fileno())
    root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(root_fd)
    finally:
        os.close(root_fd)
    return result


try:
    request = json.load(sys.stdin)
    root = request["root"]
    if request["action"] == "initialize":
        response = initialize(root)
    elif request["action"] == "stage":
        response = stage(root, request.get("expectedSha"))
    else:
        raise ValueError("action")
    sys.stdout.write(json.dumps(response, separators=(",", ":")))
except Exception:
    # Backend or Git errors can contain credential placeholders or hostile repository text.
    sys.stderr.write("Private GitHub staging could not be verified.\n")
    raise SystemExit(71)
