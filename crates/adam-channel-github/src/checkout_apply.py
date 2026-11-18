"""Exact private checkout transaction. Invoke only while the native mutation lease is held."""
import hashlib
import fcntl
import json
import os
import stat
import subprocess
import sys

MAX_WAL = 32 * 1024 * 1024
MAX_METADATA = 200 * 1024 * 1024


def components(path):
    values = path.split("/")
    if len(path.encode()) > 4096 or any(not p or p in (".", "..") or "\x00" in p or "\\" in p for p in values):
        raise ValueError("relative path")
    return values


def directory(root, path):
    fd = os.dup(root)
    try:
        for part in components(path) if path else []:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except Exception:
        os.close(fd)
        raise


def parent(root, path):
    values = components(path)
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


def blob(root, path, expected):
    fd, name = parent(root, path)
    try:
        item = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    finally:
        os.close(fd)
    with os.fdopen(item, "rb") as stream:
        info = os.fstat(stream.fileno())
        mode = "100755" if info.st_mode & 0o111 else "100644"
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != expected["size"] or mode != expected["mode"]:
            raise ValueError("changed file")
        digest = hashlib.sha1(b"blob " + str(info.st_size).encode() + b"\0")
        for data in iter(lambda: stream.read(65536), b""):
            digest.update(data)
        if digest.hexdigest() != expected["oid"]:
            raise ValueError("changed file")


def inventory(root, skip_index=False):
    result = {}
    total = 0
    def walk(fd, prefix):
        nonlocal total
        for name in sorted(os.listdir(fd)):
            path = prefix + name
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    walk(child, path + "/")
                finally:
                    os.close(child)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                if skip_index and path == "index":
                    result[path] = [None, stat.S_IMODE(info.st_mode)]
                    continue
                total += info.st_size
                if total > MAX_METADATA:
                    raise ValueError("metadata limit")
                item = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                digest = hashlib.sha256()
                with os.fdopen(item, "rb") as stream:
                    for data in iter(lambda: stream.read(65536), b""):
                        digest.update(data)
                result[path] = [digest.hexdigest(), stat.S_IMODE(info.st_mode)]
            else:
                raise ValueError("unsafe metadata")
    walk(root, "")
    return result


def manifest(root):
    fd = os.open(root + "/target.json", os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        data = stream.read(2 * 1024 * 1024 + 1)
    if len(data) > 2 * 1024 * 1024:
        raise ValueError("manifest limit")
    result = json.loads(data)
    if len(result["files"]) > 10000:
        raise ValueError("manifest count")
    for item in result["files"]:
        if any(part.lower() == ".git" for part in components(item["path"])):
            raise ValueError("tree path")
    return result


def verify_previous(workspace, previous_root, workspace_path, fresh_transaction=None, expected=None):
    if previous_root is None:
        if sorted(os.listdir(workspace)) != ([fresh_transaction] if fresh_transaction else []):
            raise ValueError("unowned target")
        return {}
    previous = manifest(previous_root)
    if expected != previous:
        raise ValueError("unbound prior manifest")
    files = {item["path"]: item for item in previous["files"]}
    for path, item in files.items():
        blob(workspace, path, item)
    expected_fd = os.open(previous_root + "/metadata", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    actual = directory(workspace, ".git")
    try:
        native_metadata = inventory(expected_fd, True)
        digest = hashlib.sha256(json.dumps(native_metadata, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if digest != previous["metadataDigest"] or native_metadata != inventory(actual, True):
            raise ValueError("changed metadata")
    finally:
        os.close(expected_fd)
        os.close(actual)
    environment = dict(os.environ)
    environment.update({
        "GIT_DIR": previous_root + "/metadata",
        "GIT_COMMON_DIR": previous_root + "/metadata",
        "GIT_OBJECT_DIRECTORY": previous_root + "/metadata/objects",
        "GIT_WORK_TREE": previous_root + "/files",
    })
    environment["GIT_INDEX_FILE"] = workspace_path + "/.git/index"
    index = subprocess.check_output(
        ["/usr/bin/git", "--git-dir=" + previous_root + "/metadata", "ls-files", "--stage", "-z"],
        cwd=previous_root, env=environment, stderr=subprocess.DEVNULL,
    )
    rows = []
    for row in index.split(b"\0")[:-1]:
        descriptor, path = row.split(b"\t", 1)
        mode, oid, stage = descriptor.decode("ascii").split()
        if stage != "0":
            raise ValueError("unmerged index")
        rows.append((path.decode("utf-8"), mode, oid))
    if sorted(rows) != sorted((path, item["mode"], item["oid"]) for path, item in files.items()):
        raise ValueError("changed index")
    return files


def check_collisions(workspace, target, previous):
    def only_tracked(fd, prefix):
        for name in os.listdir(fd):
            path = prefix + "/" + name
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                if not any(value.startswith(path + "/") for value in previous):
                    raise ValueError("unowned directory conflict")
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    only_tracked(child, path)
                finally:
                    os.close(child)
            elif path not in previous:
                raise ValueError("untracked conflict")
    for item in target["files"]:
        values = components(item["path"])
        for index in range(1, len(values)):
            path = "/".join(values[:index])
            info = inspect(workspace, path)
            if info is not None and not stat.S_ISDIR(info.st_mode) and path not in previous:
                raise ValueError("parent conflict")
        info = inspect(workspace, item["path"])
        if info is None or item["path"] in previous:
            continue
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("untracked conflict")
        fd = directory(workspace, item["path"])
        try:
            if not any(path.startswith(item["path"] + "/") for path in previous):
                raise ValueError("unowned directory")
            only_tracked(fd, item["path"])
        finally:
            os.close(fd)


class Journal:
    def __init__(self, path, header):
        self.path = path
        self.fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        self.count = 0
        self.append({"record": "header", **header})
        parent_fd = os.open(os.path.dirname(path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)

    def append(self, value):
        data = json.dumps(value, separators=(",", ":")).encode() + b"\n"
        self.count += len(data)
        if self.count > MAX_WAL:
            raise ValueError("transaction limit")
        with os.fdopen(os.dup(self.fd), "ab", closefd=True) as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())

    def close(self):
        os.close(self.fd)


def apply(workspace, workspace_path, root, previous_root, owner, target_expected, previous_expected):
    try:
        target = manifest(root)
        if target != target_expected:
            raise ValueError("unbound target manifest")
        metadata_fd = os.open(root + "/metadata", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            metadata = inventory(metadata_fd, True)
        finally:
            os.close(metadata_fd)
        digest = hashlib.sha256(json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if digest != target["metadataDigest"]:
            raise ValueError("changed private metadata")
        target_fd = os.open(root + "/files", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for item in target["files"]:
                blob(target_fd, item["path"], item)
        finally:
            os.close(target_fd)
        previous = verify_previous(workspace, previous_root, workspace_path, expected=previous_expected)
        check_collisions(workspace, target, previous)
    except Exception:
        # This positive response from the exact trusted program proves preflight refusal. An
        # unknown transport outcome or a missing recovery file can never grant that proof.
        return {"state": "refusedBeforeWrite"}
    transaction = ".adam-checkout-" + owner["operationId"]
    if not 16 <= len(owner["operationId"]) <= 128 or any(c not in "0123456789abcdef-" for c in owner["operationId"]):
        raise ValueError("transaction identity")
    if inspect(workspace, transaction) is not None:
        raise ValueError("transaction exists")
    journal = Journal(root + "/apply.jsonl", {"owner": owner, "workspace": identity(os.fstat(workspace)), "transaction": transaction, "target":target_expected,"previous":previous_expected})
    actions = []
    def action(kind, path, destination=None, mode=None):
        record = {"record": "intent", "number": len(actions), "kind": kind, "path": path}
        if destination is not None:
            record["destination"] = destination
        if mode is not None:
            record["mode"] = mode
        info = inspect(workspace, path)
        if kind in ("move", "rmdir"):
            if info is None:
                raise ValueError("missing transaction source")
            record["identity"] = identity(info)
        journal.append(record)
        actions.append(record)
        fd, name = parent(workspace, path)
        try:
            if kind == "move":
                other, other_name = parent(workspace, destination)
                try:
                    if inspect(workspace, destination) is not None:
                        raise ValueError("transaction destination")
                    os.rename(name, other_name, src_dir_fd=fd, dst_dir_fd=other)
                    os.fsync(other)
                finally:
                    os.close(other)
            elif kind == "mkdir":
                os.mkdir(name, mode=mode, dir_fd=fd)
            elif kind == "rmdir":
                os.rmdir(name, dir_fd=fd)
            else:
                raise ValueError("transaction kind")
            os.fsync(fd)
        finally:
            os.close(fd)
        journal.append({"record": "complete", "number": record["number"]})

    def ensure(path):
        values = components(path)
        for index in range(1, len(values) + 1):
            part = "/".join(values[:index])
            if inspect(workspace, part) is None:
                action("mkdir", part, mode=0o755)
            fd = directory(workspace, part)
            os.close(fd)

    def remove_empty(path):
        fd = directory(workspace, path)
        try:
            for name in os.listdir(fd):
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if not stat.S_ISDIR(info.st_mode):
                    raise ValueError("remaining conflict")
                remove_empty(path + "/" + name)
        finally:
            os.close(fd)
        action("rmdir", path, mode=stat.S_IMODE(inspect(workspace, path).st_mode))

    try:
        action("mkdir", transaction, mode=0o700)
        action("mkdir", transaction + "/before", mode=0o700)
        for index, path in enumerate(sorted(previous)):
            action("move", path, transaction + "/before/" + str(index))
        if previous_root is not None:
            action("move", ".git", transaction + "/metadata-before")
        # Copy private staged bytes to the same volume before target renames. The copies have
        # no authority until their exact hashes have been checked against the native target.
        action("mkdir", transaction + "/after", mode=0o700)
        target_fd = directory(workspace, transaction + "/after")
        source_fd = os.open(root + "/files", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for index, item in enumerate(target["files"]):
                blob(source_fd, item["path"], item)
                copy_regular(source_fd, item["path"], target_fd, str(index), 0o755 if item["mode"] == "100755" else 0o644)
        finally:
            os.close(target_fd)
            os.close(source_fd)
        metadata = root + "/metadata"
        copy_tree(metadata, workspace, transaction + "/metadata-after")
        for index, item in enumerate(target["files"]):
            values = components(item["path"])
            info = inspect(workspace, item["path"])
            if info is not None:
                remove_empty(item["path"])
            if len(values) > 1:
                ensure("/".join(values[:-1]))
            action("move", transaction + "/after/" + str(index), item["path"])
        action("move", transaction + "/metadata-after", ".git")
        for item in target["files"]:
            blob(workspace, item["path"], item)
        journal.append({"record": "committed"})
        return {"state": "committed", "sha": target["sha"]}
    finally:
        journal.close()


def remove_owned_tree(root, path):
    fd = directory(root, path)
    try:
        for name in os.listdir(fd):
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                remove_owned_tree(root, path + "/" + name)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                os.unlink(name, dir_fd=fd)
            else:
                raise ValueError("unsafe transaction artifact")
        os.fsync(fd)
    finally:
        os.close(fd)
    parent_fd, name = parent(root, path)
    try:
        os.rmdir(name, dir_fd=parent_fd)
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)


def repair(workspace, workspace_path, root, previous_root, owner, target_expected, previous_expected):
    wal = root + "/apply.jsonl"
    try:
        fd = os.open(wal, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        raise ValueError("missing transaction journal")
    with os.fdopen(fd, "rb") as source:
        data = source.read(MAX_WAL + 1)
    if len(data) > MAX_WAL or not data.endswith(b"\n"):
        raise ValueError("uncertain transaction journal")
    records = [json.loads(line) for line in data.splitlines()]
    if not records or records[0].get("record") != "header":
        raise ValueError("transaction header")
    header = records[0]
    if header["owner"] != owner or header["workspace"] != identity(os.fstat(workspace)) or header["target"] != target_expected or header["previous"] != previous_expected:
        raise ValueError("transaction owner")
    transaction = ".adam-checkout-" + owner["operationId"]
    if header["transaction"] != transaction:
        raise ValueError("transaction generation")
    actions = []
    complete = set()
    repaired = set()
    repairing = None
    committed = False
    rolled_back = False
    for record in records[1:]:
        if committed or rolled_back:
            raise ValueError("records after commit")
        if record["record"] == "intent":
            if repaired or repairing is not None or record["number"] != len(actions):
                raise ValueError("transaction sequence")
            components(record["path"])
            if "destination" in record:
                components(record["destination"])
            actions.append(record)
        elif record["record"] == "complete":
            number = record["number"]
            if number != len(actions) - 1 or number in complete:
                raise ValueError("transaction completion")
            complete.add(number)
        elif record["record"] == "committed":
            if len(complete) != len(actions):
                raise ValueError("unconfirmed commit")
            committed = True
        elif record["record"] == "repairIntent":
            number = record["number"]
            if repairing is not None or number != len(actions) - len(repaired) - 1:
                raise ValueError("repair sequence")
            repairing = number
        elif record["record"] == "repairComplete":
            if repairing != record["number"]:
                raise ValueError("repair completion")
            repaired.add(repairing)
            repairing = None
        elif record["record"] == "rolledBack":
            if len(repaired) != len(actions) or repairing is not None:
                raise ValueError("unconfirmed rollback")
            rolled_back = True
        else:
            raise ValueError("transaction record")
    if committed:
        verify_previous(workspace, root, workspace_path, expected=target_expected)
        if inspect(workspace, transaction) is not None:
            remove_owned_tree(workspace, transaction)
        return {"state": "committed", "sha": manifest(root)["sha"]}
    if rolled_back:
        verify_previous(workspace, previous_root, workspace_path, transaction if previous_root is None and inspect(workspace, transaction) is not None else None, expected=previous_expected)
        if inspect(workspace, transaction) is not None:
            remove_owned_tree(workspace, transaction)
        verify_previous(workspace, previous_root, workspace_path, expected=previous_expected)
        return {"state": "rolledBack"}
    def append(record):
        encoded = json.dumps(record, separators=(",", ":")).encode() + b"\n"
        fd = os.open(wal, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
        with os.fdopen(fd, "ab") as out:
            if os.fstat(out.fileno()).st_size + len(encoded) > MAX_WAL:
                raise ValueError("transaction limit")
            out.write(encoded)
            out.flush()
            os.fsync(out.fileno())
    # A last rename can have succeeded before its completion record reached storage. Its
    # exact retained inode must exist on precisely one side; never infer completion by name.
    for record in reversed(actions):
        if record["number"] in repaired:
            continue
        if repairing != record["number"]:
            append({"record": "repairIntent", "number": record["number"]})
        repairing = record["number"]
        path = record["path"]
        kind = record["kind"]
        if kind == "move":
            source = inspect(workspace, path)
            destination = inspect(workspace, record["destination"])
            source_matches = source is not None and identity(source) == record["identity"]
            destination_matches = destination is not None and identity(destination) == record["identity"]
            if source_matches and destination is None:
                pass
            else:
                if not destination_matches or source is not None:
                    raise ValueError("uncertain rename")
                old_fd, old_name = parent(workspace, record["destination"])
                new_fd, new_name = parent(workspace, path)
                try:
                    os.rename(old_name, new_name, src_dir_fd=old_fd, dst_dir_fd=new_fd)
                    os.fsync(old_fd)
                    os.fsync(new_fd)
                finally:
                    os.close(old_fd)
                    os.close(new_fd)
        elif kind == "mkdir":
            # Protected random transaction contents are disposed together only after original
            # caller bytes and metadata have been restored and verified below.
            if path == transaction or path.startswith(transaction + "/"):
                pass
            else:
                info = inspect(workspace, path)
                if info is not None:
                    fd, name = parent(workspace, path)
                    try:
                        os.rmdir(name, dir_fd=fd)
                        os.fsync(fd)
                    finally:
                        os.close(fd)
        elif kind == "rmdir":
            info = inspect(workspace, path)
            if info is None:
                fd, name = parent(workspace, path)
                try:
                    os.mkdir(name, mode=record["mode"], dir_fd=fd)
                    os.fsync(fd)
                finally:
                    os.close(fd)
            elif identity(info) != record["identity"]:
                # An already-repaired empty directory has a new inode. Its only authority is
                # this exact native WAL and absent competing writers under the held lease.
                fd = directory(workspace, path)
                try:
                    if os.listdir(fd):
                        raise ValueError("uncertain directory repair")
                finally:
                    os.close(fd)
        else:
            raise ValueError("transaction kind")
        append({"record": "repairComplete", "number": record["number"]})
        repaired.add(record["number"])
        repairing = None
    verify_previous(workspace, previous_root, workspace_path, transaction if previous_root is None and inspect(workspace, transaction) is not None else None, expected=previous_expected)
    append({"record": "rolledBack"})
    if inspect(workspace, transaction) is not None:
        remove_owned_tree(workspace, transaction)
    verify_previous(workspace, previous_root, workspace_path, expected=previous_expected)
    return {"state": "rolledBack"}


def copy_regular(source, path, destination, name, mode):
    fd, leaf = parent(source, path)
    try:
        item = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
    finally:
        os.close(fd)
    info = os.fstat(item)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        os.close(item)
        raise ValueError("copy source")
    output = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode, dir_fd=destination)
    with os.fdopen(item, "rb") as src, os.fdopen(output, "wb") as out:
        for data in iter(lambda: src.read(65536), b""):
            out.write(data)
        out.flush()
        os.fchmod(out.fileno(), mode)
        os.fsync(out.fileno())
    os.fsync(destination)


def copy_tree(source, workspace, destination):
    # This path is protected native staging, never shared or user-provided Git metadata.
    source_fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    parent_fd, name = parent(workspace, destination)
    try:
        os.mkdir(name, mode=0o700, dir_fd=parent_fd)
        target = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
        try:
            def copy(src, dst):
                for name in os.listdir(src):
                    info = os.stat(name, dir_fd=src, follow_symlinks=False)
                    if stat.S_ISDIR(info.st_mode):
                        os.mkdir(name, mode=0o700, dir_fd=dst)
                        child_src = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=src)
                        child_dst = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dst)
                        try:
                            copy(child_src, child_dst)
                        finally:
                            os.close(child_src)
                            os.close(child_dst)
                    else:
                        copy_regular(src, name, dst, name, stat.S_IMODE(info.st_mode))
                os.fsync(dst)
            copy(source_fd, target)
        finally:
            os.close(target)
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)
        os.close(source_fd)


try:
    request = json.load(sys.stdin)
    # A transport timeout is not proof that an earlier apply process stopped. Kernel ownership
    # of this private lock must settle before another process can inspect/repair its last move.
    transaction_lock = os.open(request["root"] + "/apply.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    fcntl.flock(transaction_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    workspace = os.open(request["workspace"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if request["action"] == "apply":
            result = apply(workspace, request["workspace"], request["root"], request.get("previousRoot"), request["owner"], request["target"], request.get("previous"))
        elif request["action"] == "repair":
            result = repair(workspace, request["workspace"], request["root"], request.get("previousRoot"), request["owner"], request["target"], request.get("previous"))
        else:
            raise ValueError("unsupported transaction action")
    finally:
        os.close(workspace)
    sys.stdout.write(json.dumps(result, separators=(",", ":")))
except Exception:
    sys.stderr.write("GitHub workspace transaction remains unconfirmed.\n")
    raise SystemExit(72)
