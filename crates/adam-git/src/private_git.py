"""Trusted private Git filesystem/object primitives; mutation callers own a paused source lease."""
import base64
import fcntl
import hashlib
import json
import os
import re
import stat
import struct
import subprocess
import sys
import zlib

MAX_INDEX = 2 * 1024 * 1024
MAX_BLOB = 25 * 1024 * 1024
MAX_BYTES = 50 * 1024 * 1024
MAX_METADATA = 200 * 1024 * 1024
MAX_WAL = 32 * 1024 * 1024
MAX_FILES = 10000
OID = re.compile(r"^[0-9a-f]{40}$")
FIXED_CONFIG = b"[core]\nrepositoryformatversion = 0\nbare = false\nlogallrefupdates = false\nhooksPath = /dev/null\nfsmonitor = false\n[protocol]\nallow = never\n"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def parts(path):
    values = path.split("/")
    if len(path.encode()) > 4096 or any(not p or p in (".", "..") or "\0" in p or "\\" in p for p in values):
        raise ValueError("path")
    return values


def directory(root, path=""):
    fd = os.dup(root)
    try:
        for part in parts(path) if path else []:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except Exception:
        os.close(fd)
        raise


def directory_chain(root, path=""):
    fds = [os.dup(root)]
    try:
        for part in parts(path) if path else []:
            fds.append(os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fds[-1]))
        return fds
    except Exception:
        for fd in reversed(fds): os.close(fd)
        raise


def open_source(request):
    # The root comes only from the native handle. Selection never becomes an absolute
    # open target and every directory, including root ancestors and .git, refuses links.
    workspace = request["workspace"].rstrip("/")
    relative = request["sourceRelative"]
    if not workspace.startswith("/") or not isinstance(relative, str): raise ValueError("source scope")
    if relative: parts(relative)
    origin = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    fds = []
    try:
        fds = directory_chain(origin, workspace[1:])
        selected = directory_chain(fds[-1], relative)
        fds.extend(selected)
        metadata = directory(selected[-1], ".git")
        fds.append(metadata)
        return fds, selected[-1], metadata
    except Exception:
        for fd in reversed(fds): os.close(fd)
        raise
    finally: os.close(origin)


def source_chain(request, workspace, metadata):
    fds, selected, git = open_source(request)
    try:
        if identity(os.fstat(selected)) != identity(os.fstat(workspace)) or identity(os.fstat(git)) != identity(os.fstat(metadata)):
            raise ValueError("source directory replaced")
        return [identity(os.fstat(fd)) for fd in fds]
    finally:
        for fd in reversed(fds): os.close(fd)


def parent(root, path):
    values = parts(path)
    return directory(root, "/".join(values[:-1])), values[-1]


def inspect(root, path):
    try:
        fd, name = parent(root, path)
    except (FileNotFoundError, NotADirectoryError):
        return None
    try:
        return os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    finally:
        os.close(fd)


def identity(info):
    return [info.st_dev, info.st_ino]


def read(root, path, limit):
    fd, name = parent(root, path)
    try:
        item = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    finally:
        os.close(fd)
    with os.fdopen(item, "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > limit:
            raise ValueError("file")
        data = stream.read(limit + 1)
        after = os.fstat(stream.fileno())
        if len(data) > limit or len(data) != before.st_size or (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError("changed read")
        return data, {"identity": identity(before), "mode": stat.S_IMODE(before.st_mode), "size": len(data), "sha256": digest(data)}


def write_new(root, path, data, mode=0o600):
    fd, name = parent(root, path)
    try:
        item = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode, dir_fd=fd)
        with os.fdopen(item, "wb") as out:
            out.write(data)
            out.flush()
            os.fchmod(out.fileno(), mode)
            os.fsync(out.fileno())
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure(root, path):
    fd = os.dup(root)
    try:
        for part in parts(path):
            try:
                os.mkdir(part, mode=0o700, dir_fd=fd)
                os.fsync(fd)
            except FileExistsError:
                pass
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
    finally:
        os.close(fd)


def scan(root, prefix="", content=False):
    result = {}
    total = [0, 0]
    def walk(fd, path):
        for name in sorted(os.listdir(fd)):
            relative = path + name
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            total[0] += 1
            if total[0] > 30000:
                raise ValueError("metadata count")
            if stat.S_ISDIR(info.st_mode):
                result[relative + "/"] = [identity(info), stat.S_IMODE(info.st_mode)]
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    walk(child, relative + "/")
                finally:
                    os.close(child)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                total[1] += info.st_size
                if total[1] > MAX_METADATA:
                    raise ValueError("metadata size")
                result[relative] = read(root, relative, MAX_METADATA)[1] if content else [identity(info), stat.S_IMODE(info.st_mode), info.st_size]
            else:
                raise ValueError("metadata type")
    fd = directory(root, prefix)
    try:
        if prefix:
            info = os.fstat(fd)
            result[prefix + "/"] = [identity(info), stat.S_IMODE(info.st_mode)]
        walk(fd, prefix + "/" if prefix else "")
    finally:
        os.close(fd)
    return result


def trusted(path):
    actual = os.path.realpath(path)
    if not actual.startswith("/") or actual == "/workspace" or actual.startswith("/workspace/"):
        raise ValueError("tool path")
    item = actual
    while True:
        info = os.stat(item)
        if info.st_uid != 0 or info.st_mode & 0o022 or (item == actual and not stat.S_ISREG(info.st_mode)):
            raise ValueError("tool owner")
        above = os.path.dirname(item)
        if above == item:
            break
        item = above
    if not os.access(actual, os.X_OK):
        raise ValueError("tool mode")
    return actual


def environment(root, worktree=True):
    result = {"PATH": "/usr/bin:/bin", "HOME": root + "/home", "XDG_CONFIG_HOME": root + "/config", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_SYSTEM": "/dev/null", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_COUNT": "0", "GIT_NO_REPLACE_OBJECTS": "1", "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0", "GIT_ATTR_NOSYSTEM": "1"}
    if worktree:
        result.update({"GIT_DIR": root + "/metadata", "GIT_COMMON_DIR": root + "/metadata", "GIT_OBJECT_DIRECTORY": root + "/metadata/objects", "GIT_INDEX_FILE": root + "/metadata/index", "GIT_WORK_TREE": root + "/worktree"})
    return result


def git(root, *args, limit=MAX_INDEX):
    command = [trusted("/usr/bin/git"), "--no-replace-objects", "--git-dir=" + root + "/metadata", *args]
    with subprocess.Popen(command, cwd=root, env=environment(root), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as child:
        data = child.stdout.read(limit + 1)
        if len(data) > limit:
            child.kill()
            child.wait()
            raise ValueError("Git output limit")
        if child.wait() != 0:
            raise ValueError("Git query")
        return data


def index_format(data):
    if len(data) < 32 or data[:4] != b"DIRC" or hashlib.sha1(data[:-20]).digest() != data[-20:]:
        raise ValueError("index format")
    version, count = struct.unpack(">II", data[4:12])
    if version not in (2, 3) or count > MAX_FILES:
        raise ValueError("index version")
    offset = 12
    for _ in range(count):
        start = offset
        if offset + 62 > len(data) - 20:
            raise ValueError("index entry")
        flags = struct.unpack(">H", data[offset + 60:offset + 62])[0]
        offset += 62
        if flags & 0x4000:
            if version != 3:
                raise ValueError("index flags")
            offset += 2
        end = data.find(b"\0", offset, len(data) - 20)
        if end < 0:
            raise ValueError("index name")
        offset = start + ((end + 1 - start + 7) // 8) * 8
    while offset < len(data) - 20:
        if offset + 8 > len(data) - 20:
            raise ValueError("index extension")
        name, size = data[offset:offset + 4], struct.unpack(">I", data[offset + 4:offset + 8])[0]
        if name in (b"link", b"sdir") or offset + 8 + size > len(data) - 20:
            raise ValueError("split or sparse index")
        offset += 8 + size
    if offset != len(data) - 20:
        raise ValueError("index boundary")


def safe_path(raw):
    value = raw.decode("utf-8", errors="strict")
    if any(part.lower() == ".git" for part in parts(value)):
        raise ValueError("tracked metadata path")
    return value


def entries(root, tree=False):
    data = git(root, "ls-tree", "-rz", "--full-tree", "HEAD") if tree else git(root, "ls-files", "--stage", "-z")
    if data and not data.endswith(b"\0"):
        raise ValueError("tracked manifest boundary")
    result = {}
    for row in data.split(b"\0")[:-1]:
        header, raw = row.split(b"\t", 1)
        mode, oid, stage = (header.decode().split()[0], header.decode().split()[2], "0") if tree else header.decode().split()
        if mode != "100644" or stage != "0" or not OID.fullmatch(oid):
            raise ValueError("unsupported tracked mode")
        path = safe_path(raw)
        if path in result or len(result) >= MAX_FILES:
            raise ValueError("tracked count")
        result[path] = {"path": path, "mode": mode, "oid": oid}
    return result


def verified_object(root, oid, kind, limit):
    if not OID.fullmatch(oid) or git(root, "cat-file", "-t", oid).decode().strip() != kind:
        raise ValueError("source object type")
    size = int(git(root, "cat-file", "-s", oid).strip())
    if size < 0 or size > limit:
        raise ValueError("source object size")
    body = git(root, "cat-file", kind, oid, limit=limit)
    raw = kind.encode() + b" " + str(len(body)).encode() + b"\0" + body
    if len(body) != size or hashlib.sha1(raw).hexdigest() != oid:
        raise ValueError("source object hash")
    return body


def verify_head_objects(root, head):
    commit = verified_object(root, head, "commit", 128 * 1024)
    trees = [line[5:].decode("ascii") for line in commit.split(b"\n\n", 1)[0].splitlines() if line.startswith(b"tree ")]
    if len(trees) != 1:
        raise ValueError("source commit tree")
    pending = trees[:]
    seen = set()
    total = 0
    while pending:
        oid = pending.pop()
        if oid in seen:
            continue
        seen.add(oid)
        if len(seen) > MAX_FILES:
            raise ValueError("source tree count")
        body = verified_object(root, oid, "tree", MAX_INDEX)
        total += len(body)
        if total > MAX_BYTES:
            raise ValueError("source tree size")
        offset = 0
        while offset < len(body):
            separator = body.find(b" ", offset)
            end = body.find(b"\0", separator + 1)
            if separator < offset or end < 0 or end + 21 > len(body):
                raise ValueError("source tree entry")
            mode, name = body[offset:separator], body[separator + 1:end]
            if b"/" in name:
                raise ValueError("source tree path")
            safe_path(name)
            child = body[end + 1:end + 21].hex()
            if mode == b"40000":
                pending.append(child)
            elif mode != b"100644":
                raise ValueError("source tree mode")
            offset = end + 21


def source_fingerprint(workspace, metadata, tracked, reference, ignore=(), normalize=None):
    index = read(metadata, "index", MAX_INDEX)[1]
    head = read(metadata, "HEAD", 4096)[1]
    refs = scan(metadata, "refs", True)
    for path in ignore:
        refs.pop(path, None)
    if normalize is not None:
        refs[reference] = normalize
    files = {}
    total = 0
    for item in tracked:
        path = item["path"]
        info = inspect(workspace, path)
        if info is None:
            files[path] = None
        else:
            data, signature = read(workspace, path, MAX_BLOB)
            if info.st_mode & 0o111:
                raise ValueError("executable worktree file")
            total += len(data)
            if total > MAX_BYTES:
                raise ValueError("worktree size")
            files[path] = signature
    return digest(canonical({"workspace": identity(os.fstat(workspace)), "metadata": identity(os.fstat(metadata)), "index": index, "head": head, "refs": refs, "files": files}))


def copy_regular(source, path, target, target_path, mode=0o600):
    data, _ = read(source, path, MAX_METADATA)
    values = parts(target_path)
    if len(values) > 1:
        ensure(target, "/".join(values[:-1]))
    write_new(target, target_path, data, mode)


def source_structure(metadata):
    inventory = scan(metadata)
    if any(path == "packed-refs" or path == "commondir" or path.startswith("sharedindex.") or path in ("objects/info/alternates", "objects/info/http-alternates", "info/grafts") or path.startswith("worktrees/") for path in inventory):
        raise ValueError("shared Git metadata")
    return inventory


def verify_object(data, oid, raw):
    decoder = zlib.decompressobj()
    value = decoder.decompress(data, MAX_BLOB + 256)
    if decoder.unconsumed_tail or not decoder.eof or decoder.unused_data or value != raw or hashlib.sha1(value).hexdigest() != oid:
        raise ValueError("object collision")


class Journal:
    def __init__(self, root, header):
        self.path = root + "/apply.jsonl"
        self.fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND | os.O_NOFOLLOW, 0o600)
        self.append({"record": "header", **header})
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def append(self, record):
        value = canonical(record) + b"\n"
        if os.fstat(self.fd).st_size + len(value) > MAX_WAL:
            raise ValueError("journal size")
        with os.fdopen(os.dup(self.fd), "ab") as out:
            out.write(value); out.flush(); os.fsync(out.fileno())

    def close(self):
        os.close(self.fd)


def signature_matches(metadata, path, signature):
    try:
        return read(metadata, path, MAX_INDEX)[1] == signature
    except (FileNotFoundError, ValueError):
        return False


def rename(metadata, source, destination):
    old, old_name = parent(metadata, source)
    new, new_name = parent(metadata, destination)
    try:
        if inspect(metadata, destination) is not None:
            raise ValueError("rename collision")
        os.rename(old_name, new_name, src_dir_fd=old, dst_dir_fd=new)
        os.fsync(old); os.fsync(new)
    finally:
        os.close(old); os.close(new)
