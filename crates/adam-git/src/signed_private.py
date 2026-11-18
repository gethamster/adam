"""Trusted signed-index snapshot and ref transaction; caller owns the paused mutation lease."""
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


def snapshot(request, root, workspace, metadata):
    if request["source"] != request["workspace"] or os.path.realpath(request["source"]) != os.path.realpath(request["workspace"]):
        raise ValueError("mounted root required")
    inventory = source_structure(metadata)
    index, index_signature = read(metadata, "index", MAX_INDEX)
    index_format(index)
    head, _ = read(metadata, "HEAD", 4096)
    reference = "refs/heads/" + request["branch"]
    parts(reference)
    if head != ("ref: " + reference + "\n").encode():
        raise ValueError("current branch required")
    ref_data, reference_signature = read(metadata, reference, 4096)
    head_oid = ref_data.decode().strip()
    if not OID.fullmatch(head_oid) or ref_data != (head_oid + "\n").encode():
        raise ValueError("loose ref required")
    root_path = request["root"]
    git_binary = trusted("/usr/bin/git")
    execution = subprocess.check_output([git_binary, "--exec-path"], cwd=root_path, env=environment(root_path, False), stderr=subprocess.DEVNULL).decode().strip()
    for helper in ("git-remote-https", "git-index-pack", "git-unpack-objects"):
        trusted(os.path.join(execution, helper))
    for name in ("home", "config", "template", "worktree"):
        os.mkdir(name, mode=0o700, dir_fd=root)
    root_path = request["root"]
    subprocess.run([git_binary, "init", "--quiet", "--bare", "--object-format=sha1", "--template=" + root_path + "/template", root_path + "/metadata"], cwd=root_path, env=environment(root_path, False), check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    private = os.open(root_path + "/metadata", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        config = os.open("config", os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, dir_fd=private)
        with os.fdopen(config, "wb") as out:
            out.write(FIXED_CONFIG); out.flush(); os.fsync(out.fileno())
        # This HEAD belongs only to the fresh private init; source metadata is never removed.
        os.unlink("HEAD", dir_fd=private)
        for path, value in inventory.items():
            if path.endswith("/"):
                continue
            if path in ("HEAD", "index") or path.startswith("objects/") or path.startswith("refs/"):
                copy_regular(metadata, path, private, path)
        write_new(root, "original-index", index)
        verify_head_objects(root_path, head_oid)
        tracked = entries(root_path)
        previous = entries(root_path, True)
        all_tracked = {**previous, **tracked}
        total = 0
        for item in all_tracked.values():
            path = item["path"]
            if inspect(workspace, path) is None:
                if path in tracked:
                    raise ValueError("missing indexed worktree file")
                continue
            data, signature = read(workspace, path, MAX_BLOB)
            total += len(data)
            if total > MAX_BYTES or signature["mode"] & 0o111:
                raise ValueError("worktree size or mode")
            if path in tracked:
                blob = verified_object(root_path, tracked[path]["oid"], "blob", MAX_BLOB)
                if data != blob or hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest() != tracked[path]["oid"]:
                    raise ValueError("unstaged indexed worktree data")
            target = "worktree/" + path
            ensure(root, target.rsplit("/", 1)[0])
            write_new(root, target, data, 0o644)
        tree = git(root_path, "write-tree").decode().strip()
        if not OID.fullmatch(tree):
            raise ValueError("index tree")
        # write-tree may refresh cache extensions; return the exact source index bytes instead.
        fd = os.open("index", os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, dir_fd=private)
        with os.fdopen(fd, "wb") as out:
            out.write(index); out.flush(); os.fsync(out.fileno())
        fingerprint = source_fingerprint(workspace, metadata, list(all_tracked.values()), reference)
        stage = {"version": 1, "root": root_path, "workspace": request["workspace"], "source": request["source"], "sourceMetadata": request["source"] + "/.git", "worktree": root_path + "/worktree", "metadata": root_path + "/metadata", "index": root_path + "/metadata/index", "gitExecPath": execution, "headRef": reference, "headOid": head_oid, "indexTreeOid": tree, "indexSignature": index_signature, "referenceSignature": reference_signature, "fingerprint": fingerprint, "tracked": list(all_tracked.values()), "ownerDigest": digest(canonical(request["owner"]))}
        if len(canonical(stage)) > MAX_INDEX:
            raise ValueError("snapshot size")
        os.fsync(private); os.fsync(root)
        return {"state": "snapshotted", "stage": stage}
    finally:
        os.close(private)


def verify_stage(request):
    expected = request["expected"]
    root = request["root"]
    if expected["version"] != 1 or expected["root"] != root or expected["workspace"] != request["workspace"] or expected["source"] != request["workspace"] or expected["sourceMetadata"] != request["workspace"] + "/.git" or expected["ownerDigest"] != digest(canonical(request["owner"])):
        raise ValueError("native stage binding")
    if len(canonical(expected)) > MAX_INDEX or len(expected["tracked"]) > MAX_FILES or not OID.fullmatch(request["accepted"]):
        raise ValueError("stage limits")
    for key, suffix in (("metadata", "/metadata"), ("worktree", "/worktree"), ("index", "/metadata/index")):
        if expected[key] != root + suffix:
            raise ValueError("private path binding")
    if not expected["headRef"].startswith("refs/heads/"):
        raise ValueError("branch binding")
    parts(expected["headRef"])
    for item in expected["tracked"]:
        safe_path(item["path"].encode())
    private = os.open(root + "/metadata", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if read(private, "config", 4096)[0] != FIXED_CONFIG or read(root_fd, "original-index", MAX_INDEX)[1]["sha256"] != expected["indexSignature"]["sha256"]:
            raise ValueError("private source changed")
    finally:
        os.close(private); os.close(root_fd)
    accepted = request["accepted"]
    if git(root, "rev-parse", "--verify", "FETCH_HEAD^{commit}").decode().strip() != accepted or git(root, "rev-parse", "--verify", accepted + "^{tree}").decode().strip() != expected["indexTreeOid"]:
        raise ValueError("accepted commit binding")
    body = git(root, "cat-file", "commit", accepted, limit=128 * 1024)
    header = body.split(b"\n\n", 1)[0].splitlines()
    if [line[7:].decode() for line in header if line.startswith(b"parent ")] != [expected["headOid"]]:
        raise ValueError("accepted parent")
    return expected


def object_plan(root, expected, accepted):
    objects = {accepted: "commit", expected["headOid"]: "commit"}
    for revision in (accepted, expected["headOid"]):
        tree = git(root, "rev-parse", revision + "^{tree}").decode().strip()
        objects[tree] = "tree"
        for row in git(root, "ls-tree", "-rtz", "--full-tree", revision).split(b"\0")[:-1]:
            header, _ = row.split(b"\t", 1)
            mode, kind, oid = header.decode().split()
            if kind not in ("blob", "tree") or mode not in ("100644", "040000") or not OID.fullmatch(oid):
                raise ValueError("accepted object mode")
            objects[oid] = kind
    result = []
    total = 0
    for oid, kind in sorted(objects.items()):
        if not OID.fullmatch(oid):
            raise ValueError("object identity")
        size = int(git(root, "cat-file", "-s", oid).strip())
        if size < 0 or size > MAX_BLOB:
            raise ValueError("object size")
        body = git(root, "cat-file", kind, oid, limit=MAX_BLOB)
        raw = kind.encode() + b" " + str(len(body)).encode() + b"\0" + body
        if len(body) != size or hashlib.sha1(raw).hexdigest() != oid:
            raise ValueError("object hash")
        compressed = zlib.compress(raw)
        total += len(compressed)
        if total > MAX_METADATA:
            raise ValueError("object plan size")
        result.append((oid, compressed, raw))
    return result


def verify_object(data, oid, raw):
    decoder = zlib.decompressobj()
    value = decoder.decompress(data, MAX_BLOB + 256)
    if decoder.unconsumed_tail or not decoder.eof or decoder.unused_data or value != raw or hashlib.sha1(value).hexdigest() != oid:
        raise ValueError("object collision")


def install_objects(metadata, plan, nonce):
    for oid, compressed, raw in plan:
        path = "objects/" + oid[:2] + "/" + oid[2:]
        if inspect(metadata, path) is not None:
            verify_object(read(metadata, path, MAX_BLOB + 128 * 1024)[0], oid, raw)
            continue
        ensure(metadata, "objects/" + oid[:2])
        temporary = "objects/" + oid[:2] + "/.adam-signed-" + nonce + "-" + oid
        write_new(metadata, temporary, compressed)
        fd, name = parent(metadata, path)
        temp_fd, temp_name = parent(metadata, temporary)
        try:
            try:
                os.link(temp_name, name, src_dir_fd=temp_fd, dst_dir_fd=fd, follow_symlinks=False)
            except FileExistsError:
                verify_object(read(metadata, path, MAX_BLOB + 128 * 1024)[0], oid, raw)
            os.unlink(temp_name, dir_fd=temp_fd)
            os.fsync(fd)
        finally:
            os.close(fd); os.close(temp_fd)


def preflight_objects(metadata, plan, nonce):
    for oid, _, raw in plan:
        path = "objects/" + oid[:2] + "/" + oid[2:]
        temporary = "objects/" + oid[:2] + "/.adam-signed-" + nonce + "-" + oid
        if inspect(metadata, temporary) is not None:
            raise ValueError("existing object temporary")
        if inspect(metadata, path) is not None:
            verify_object(read(metadata, path, MAX_BLOB + 128 * 1024)[0], oid, raw)


def repair_object_temps(metadata, plan, nonce, committed):
    # A bound journal exists only after every one of these names was proven absent while
    # the provider pause was held. Never remove another path, including an unknown suffix.
    for oid, compressed, raw in plan:
        final = "objects/" + oid[:2] + "/" + oid[2:]
        temporary = "objects/" + oid[:2] + "/.adam-signed-" + nonce + "-" + oid
        info = inspect(metadata, temporary)
        if info is not None:
            fd, name = parent(metadata, temporary)
            try:
                item = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                with os.fdopen(item, "rb") as stream:
                    current = os.fstat(stream.fileno())
                    data = stream.read(len(compressed) + 1)
                if not stat.S_ISREG(current.st_mode) or current.st_nlink not in (1, 2) or len(data) > len(compressed) or not compressed.startswith(data):
                    raise ValueError("unknown object temporary")
                if current.st_nlink == 2:
                    destination = inspect(metadata, final)
                    if destination is None or identity(destination) != identity(current) or data != compressed:
                        raise ValueError("unknown object link")
                os.unlink(name, dir_fd=fd); os.fsync(fd)
            finally:
                os.close(fd)
        if inspect(metadata, final) is not None:
            verify_object(read(metadata, final, MAX_BLOB + 128 * 1024)[0], oid, raw)
        elif committed:
            raise ValueError("missing committed object")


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


def transaction_paths(expected, owner):
    nonce = digest(canonical(owner))[:32]
    prefix = expected["headRef"].rsplit("/", 1)[0] + "/.adam-signed-" + nonce
    return nonce, prefix + ".before", prefix + ".after"


def signature_matches(metadata, path, signature):
    try:
        return read(metadata, path, MAX_INDEX)[1] == signature
    except (FileNotFoundError, ValueError):
        return False


def current_fingerprint(workspace, metadata, expected, before, after, committed=False):
    normalize = expected["referenceSignature"] if committed else None
    return source_fingerprint(workspace, metadata, expected["tracked"], expected["headRef"], (before, after), normalize)


def verify_ref(metadata, reference, accepted):
    data, info = read(metadata, reference, 4096)
    if data != (accepted + "\n").encode():
        raise ValueError("ref target")
    return info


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


def cleanup_ref_files(metadata, expected, before, after, accepted, partial_after=False):
    for path, expected_data in ((before, (expected["headOid"] + "\n").encode()), (after, (accepted + "\n").encode())):
        if inspect(metadata, path) is None:
            continue
        data, _ = read(metadata, path, 4096)
        if data != expected_data and not (partial_after and path == after and expected_data.startswith(data)):
            raise ValueError("transaction artifact")
        fd, name = parent(metadata, path)
        try:
            os.unlink(name, dir_fd=fd); os.fsync(fd)
        finally:
            os.close(fd)


def apply(request, workspace, metadata):
    expected = verify_stage(request)
    nonce, before, after = transaction_paths(expected, request["owner"])
    # A positive refusal is emitted only by this exact helper before its first source write.
    try:
        source_structure(metadata)
    except Exception:
        return {"state": "refused_before_write"}
    if source_fingerprint(workspace, metadata, expected["tracked"], expected["headRef"]) != expected["fingerprint"] or inspect(metadata, before) is not None or inspect(metadata, after) is not None:
        return {"state": "refused_before_write"}
    plan = object_plan(request["root"], expected, request["accepted"])
    preflight_objects(metadata, plan, nonce)
    journal = Journal(request["root"], {"owner": request["owner"], "expected": expected, "accepted": request["accepted"]})
    try:
        install_objects(metadata, plan, nonce)
        journal.append({"record": "afterIntent"})
        write_new(metadata, after, (request["accepted"] + "\n").encode(), expected["referenceSignature"]["mode"])
        new_signature = read(metadata, after, 4096)[1]
        journal.append({"record": "afterComplete", "identity": new_signature})
        for number, (source, destination, signature) in enumerate(((expected["headRef"], before, expected["referenceSignature"]), (after, expected["headRef"], new_signature))):
            journal.append({"record": "intent", "number": number, "source": source, "destination": destination, "identity": signature})
            if not signature_matches(metadata, source, signature):
                raise ValueError("ref source changed")
            rename(metadata, source, destination)
            journal.append({"record": "complete", "number": number})
        verify_ref(metadata, expected["headRef"], request["accepted"])
        if current_fingerprint(workspace, metadata, expected, before, after, True) != expected["fingerprint"]:
            raise ValueError("post-apply source changed")
        journal.append({"record": "committed"})
        cleanup_ref_files(metadata, expected, before, after, request["accepted"])
        return {"state": "committed", "sha": request["accepted"]}
    finally:
        journal.close()


def repair(request, workspace, metadata):
    expected = verify_stage(request)
    nonce, before, after = transaction_paths(expected, request["owner"])
    root_fd = os.open(request["root"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        data, _ = read(root_fd, "apply.jsonl", MAX_WAL)
    finally:
        os.close(root_fd)
    if not data.endswith(b"\n"):
        raise ValueError("incomplete journal")
    records = [json.loads(line) for line in data.splitlines()]
    if not records or records[0] != {"record": "header", "owner": request["owner"], "expected": expected, "accepted": request["accepted"]}:
        raise ValueError("journal authority")
    actions = []; completed = set(); repaired = set(); repairing = None
    after_signature = None; after_intent = False; committed = False; rolled_back = False
    for item in records[1:]:
        kind = item.get("record")
        if committed or rolled_back:
            raise ValueError("journal after settlement")
        if kind == "afterIntent" and not after_intent and not actions and item == {"record": kind}:
            after_intent = True
        elif kind == "afterComplete" and after_intent and after_signature is None and not actions and set(item) == {"record", "identity"}:
            after_signature = item["identity"]
        elif kind == "intent" and not repaired and repairing is None and after_signature is not None:
            number = len(actions)
            if number > 1 or len(completed) != number:
                raise ValueError("journal order")
            source, destination, signature = (expected["headRef"], before, expected["referenceSignature"]) if number == 0 else (after, expected["headRef"], after_signature)
            if item != {"record": kind, "number": number, "source": source, "destination": destination, "identity": signature}:
                raise ValueError("journal action")
            actions.append(item)
        elif kind == "complete" and actions and item == {"record": kind, "number": len(actions) - 1} and item["number"] not in completed and repairing is None:
            completed.add(item["number"])
        elif kind == "committed" and item == {"record": kind} and len(actions) == 2 and len(completed) == 2 and not repaired and repairing is None:
            committed = True
        elif kind == "repairIntent" and actions and item == {"record": kind, "number": len(actions) - len(repaired) - 1} and repairing is None:
            repairing = item["number"]
        elif kind == "repairComplete" and repairing is not None and item == {"record": kind, "number": repairing}:
            repaired.add(repairing); repairing = None
        elif kind == "rolledBack" and item == {"record": kind} and len(repaired) == len(actions) and repairing is None:
            rolled_back = True
        else:
            raise ValueError("journal record")
    if repairing is not None and (repairing < 0 or repairing >= len(actions) or repairing in repaired):
        raise ValueError("incomplete repair sequence")
    repair_object_temps(metadata, object_plan(request["root"], expected, request["accepted"]), nonce, committed)
    source_structure(metadata)
    if committed:
        verify_ref(metadata, expected["headRef"], request["accepted"])
        if current_fingerprint(workspace, metadata, expected, before, after, True) != expected["fingerprint"]:
            raise ValueError("changed committed source")
        cleanup_ref_files(metadata, expected, before, after, request["accepted"])
        return {"state": "repaired", "sha": request["accepted"]}
    fd = os.open(request["root"] + "/apply.jsonl", os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
    journal = object.__new__(Journal); journal.fd = fd
    try:
        for item in reversed(actions):
            number = item["number"]
            if number in repaired:
                continue
            if repairing != number:
                journal.append({"record": "repairIntent", "number": number})
            source, destination = item["source"], item["destination"]
            if signature_matches(metadata, source, item["identity"]) and inspect(metadata, destination) is None:
                pass
            elif signature_matches(metadata, destination, item["identity"]) and inspect(metadata, source) is None:
                rename(metadata, destination, source)
            else:
                raise ValueError("unknown rename outcome")
            journal.append({"record": "repairComplete", "number": number})
            repaired.add(number); repairing = None
        if current_fingerprint(workspace, metadata, expected, before, after) != expected["fingerprint"]:
            raise ValueError("changed repaired source")
        if not rolled_back:
            journal.append({"record": "rolledBack"})
        cleanup_ref_files(metadata, expected, before, after, request["accepted"], after_intent and after_signature is None)
        return {"state": "repaired"}
    finally:
        journal.close()


try:
    request = json.load(sys.stdin)
    root_path = request["root"]
    workspace_path = request["workspace"]
    if not isinstance(request["owner"], dict) or len(canonical(request["owner"])) > 16384 or not root_path.startswith("/") or not workspace_path.startswith("/") or os.path.commonpath((os.path.realpath(root_path), os.path.realpath(workspace_path))) == os.path.realpath(workspace_path):
        raise ValueError("scope")
    if request["action"] == "snapshot":
        os.mkdir(root_path, mode=0o700)
        parent_fd = os.open(os.path.dirname(root_path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    root_fd = os.open(root_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    lock = os.open("state.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=root_fd)
    fcntl.flock(lock, fcntl.LOCK_EX)
    workspace_fd = os.open(workspace_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    metadata_fd = directory(workspace_fd, ".git")
    try:
        if request["action"] == "snapshot":
            response = snapshot(request, root_fd, workspace_fd, metadata_fd)
        elif request["action"] == "apply":
            response = apply(request, workspace_fd, metadata_fd)
        elif request["action"] == "repair":
            response = repair(request, workspace_fd, metadata_fd)
        else:
            raise ValueError("action")
        sys.stdout.write(json.dumps(response, separators=(",", ":")))
    finally:
        os.close(metadata_fd); os.close(workspace_fd); os.close(lock); os.close(root_fd)
except Exception:
    sys.stderr.write("Private signed Git transaction could not be verified.\n")
    raise SystemExit(71)
