"""Explicit private fetch; only validated objects and FETCH_HEAD may enter the paused source."""
import resource
import signal
import time

FETCH_CONFIG = b"[core]\nrepositoryformatversion = 0\nbare = true\nlogallrefupdates = false\nhooksPath = /dev/null\nfsmonitor = false\n[protocol]\nallow = never\n"
FETCH_MAX_PACK = 64 * 1024 * 1024
FETCH_MAX_PRIVATE = 200 * 1024 * 1024
FETCH_MAX_OBJECT = 50 * 1024 * 1024
FETCH_MAX_DECODED = 200 * 1024 * 1024
FETCH_MAX_OBJECTS = 10000
FETCH_MAX_DEPTH = 256


def fetch_limits():
    resource.setrlimit(resource.RLIMIT_FSIZE, (FETCH_MAX_PACK, FETCH_MAX_PACK))
    resource.setrlimit(resource.RLIMIT_AS, (512 * 1024 * 1024, 512 * 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))


def private_size(root):
    total = count = 0
    for path, dirs, files in os.walk(root, followlinks=False):
        for name in dirs + files:
            info = os.lstat(os.path.join(path, name))
            if stat.S_ISLNK(info.st_mode) or not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
                raise ValueError("private file type")
            count += 1
            total += info.st_size if stat.S_ISREG(info.st_mode) else 0
            if count > 30000 or total > FETCH_MAX_PRIVATE:
                raise ValueError("live private directory bound")
    return total


def query(root, args, limit):
    command = [trusted("/usr/bin/git"), "--no-replace-objects", "--git-dir=" + root + "/metadata", *args]
    with subprocess.Popen(command, cwd=root, env=environment(root, False), preexec_fn=fetch_limits,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as child:
        value = child.stdout.read(limit + 1)
        if len(value) > limit:
            child.kill(); child.wait()
            raise ValueError("Git query bound")
        if child.wait() != 0:
            raise ValueError("Git query refused")
        return value


def source_state(workspace, metadata):
    inventory = source_structure(metadata)
    if any(path == "shallow" or path.endswith(".promisor") for path in inventory):
        raise ValueError("shallow or promisor source")
    index_format(read(metadata, "index", MAX_INDEX)[0])
    head = read(metadata, "HEAD", 4096)[0]
    if not head.startswith(b"ref: refs/heads/") or not head.endswith(b"\n"):
        raise ValueError("ordinary symbolic source HEAD required")
    reference = head[5:-1].decode("utf-8")
    parts(reference)
    oid = read(metadata, reference, 4096)[0]
    if not OID.fullmatch(oid.decode().strip()) or oid != (oid.decode().strip() + "\n").encode():
        raise ValueError("ordinary loose SHA1 source ref required")
    files = {}; total = [0, 0]
    def walk(fd, prefix):
        for name in sorted(os.listdir(fd)):
            if not prefix and name == ".git": continue
            path = prefix + name; info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            total[0] += 1
            if total[0] > MAX_FILES: raise ValueError("source worktree count")
            if stat.S_ISDIR(info.st_mode):
                files[path + "/"] = [identity(info), stat.S_IMODE(info.st_mode)]
                nested = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try: walk(nested, path + "/")
                finally: os.close(nested)
            else:
                total[1] += info.st_size
                if total[1] > MAX_METADATA: raise ValueError("source worktree size")
                files[path] = read(workspace, path, FETCH_MAX_OBJECT)[1]
    walk(workspace, "")
    return {"workspace": identity(os.fstat(workspace)), "metadata": identity(os.fstat(metadata)),
            "files": files, "git": scan(metadata, content=True)}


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


def binding(request, chain=None):
    value = {key: request[key] for key in ("session", "tool", "call", "parentScope", "workspace", "sourceRelative", "url", "reference")}
    value["sourceChain"] = request["expected"]["sourceChain"] if chain is None else chain
    return value


def dispatch(request, begin=False, chain=None):
    path = request["dispatch"]
    control = request["control"]
    if not path.startswith(control + "/fetch-dispatch/"): raise ValueError("dispatch scope")
    count = 0
    for _, dirs, files in os.walk(control + "/fetch-dispatch", followlinks=False):
        count += len(dirs) + len(files)
        if count >= 4096: raise ValueError("dispatch record bound")
    control_fd = os.open(control, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        relative = path[len(control) + 1:]; ensure(control_fd, relative)
        fd = directory(control_fd, relative)
        try:
            data = canonical(binding(request, chain))
            if inspect(fd, "binding.json") is None: write_new(fd, "binding.json", data)
            elif read(fd, "binding.json", 16384)[0] != data: raise ValueError("call target changed")
            if inspect(fd, "requested") is not None: raise ValueError("fetch already dispatched; reconcile original operation")
            if begin: write_new(fd, "requested", b"fetch may have started\n")
        finally: os.close(fd)
    finally: os.close(control_fd)


def snapshot_fetch(request, root, workspace, metadata):
    chain = source_chain(request, workspace, metadata)
    dispatch(request, chain=chain)
    state = source_state(workspace, metadata)
    if source_chain(request, workspace, metadata) != chain: raise ValueError("source path changed")
    original = inspect(metadata, "FETCH_HEAD")
    if original is not None: write_new(root, "original-fetch-head", read(metadata, "FETCH_HEAD", 128 * 1024)[0])
    for name in ("home", "config", "template", "verified"): os.mkdir(name, 0o700, dir_fd=root)
    git_binary = trusted("/usr/bin/git")
    execution = subprocess.check_output([git_binary, "--exec-path"], cwd=request["root"], env=environment(request["root"], False)).decode().strip()
    for helper in ("git-remote-https", "git-index-pack", "git-unpack-objects"): trusted(os.path.join(execution, helper))
    subprocess.run([git_binary, "init", "--quiet", "--bare", "--object-format=sha1", "--template=" + request["root"] + "/template", request["root"] + "/metadata"],
                   cwd=request["root"], env=environment(request["root"], False), check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    private = directory(root, "metadata")
    try:
        fd = os.open("config", os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, dir_fd=private)
        with os.fdopen(fd, "wb") as out: out.write(FETCH_CONFIG); out.flush(); os.fsync(out.fileno())
    finally: os.close(private)
    stage = {"version": 2, "root": request["root"], "workspace": request["workspace"],
             "binding": binding(request, chain), "ownerDigest": digest(canonical(request["owner"])), "sourceChain": chain, "state": state}
    if len(canonical(stage)) > MAX_INDEX: raise ValueError("snapshot record bound")
    write_new(root, "snapshot.json", canonical(stage))
    return stage


def validate_graph(root, accepted):
    if not OID.fullmatch(accepted): raise ValueError("fetch SHA")
    pending = [(accepted, "commit", 0)]; seen = {}; total = steps = 0
    root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        while pending:
            oid, expected_kind, depth = pending.pop(); steps += 1
            if steps > 100000 or depth > FETCH_MAX_DEPTH: raise ValueError("graph traversal bound")
            if oid in seen:
                if seen[oid]["kind"] != expected_kind: raise ValueError("graph kind mismatch")
                continue
            if len(seen) >= FETCH_MAX_OBJECTS: raise ValueError("graph object count")
            kind = query(root, ["cat-file", "-t", oid], 32).decode().strip()
            size = int(query(root, ["cat-file", "-s", oid], 32).strip())
            if kind != expected_kind or size < 0 or size > FETCH_MAX_OBJECT: raise ValueError("object kind or size")
            total += size
            if total > FETCH_MAX_DECODED: raise ValueError("graph decoded bound")
            body = query(root, ["cat-file", kind, oid], FETCH_MAX_OBJECT)
            raw = kind.encode() + b" " + str(len(body)).encode() + b"\0" + body
            if len(body) != size or hashlib.sha1(raw).hexdigest() != oid: raise ValueError("object hash")
            compressed = zlib.compress(raw)
            ensure(root_fd, "verified/" + oid[:2])
            write_new(root_fd, "verified/" + oid[:2] + "/" + oid[2:], compressed)
            seen[oid] = {"kind": kind, "size": size, "compressedSize": len(compressed), "sha256": digest(compressed)}
            if kind == "commit":
                headers = body.split(b"\n\n", 1)[0]
                if len(headers) > 128 * 1024: raise ValueError("commit headers")
                tree = []; parents = []
                for line in headers.splitlines():
                    if line.startswith(b"tree "): tree.append(line[5:].decode("ascii"))
                    elif line.startswith(b"parent "): parents.append(line[7:].decode("ascii"))
                if len(tree) != 1 or len(parents) > 1024 or any(not OID.fullmatch(value) for value in tree + parents): raise ValueError("commit graph")
                pending.extend((value, "tree", 0) for value in tree)
                pending.extend((value, "commit", 0) for value in parents)
            elif kind == "tree":
                offset = 0; names = set()
                while offset < len(body):
                    separator = body.find(b" ", offset); end = body.find(b"\0", separator + 1)
                    if separator < offset or end < 0 or end + 21 > len(body): raise ValueError("tree entry")
                    mode, name = body[offset:separator], body[separator + 1:end]
                    if b"/" in name or name in names: raise ValueError("tree name")
                    safe_path(name); names.add(name)
                    child = body[end + 1:end + 21].hex()
                    if mode == b"40000": pending.append((child, "tree", depth + 1))
                    elif mode in (b"100644", b"100755", b"120000"): pending.append((child, "blob", 0))
                    else: raise ValueError("submodule or unsupported tree mode")
                    offset = end + 21
                    if len(pending) > 100000: raise ValueError("pending traversal bound")
            private_size(root)
    finally: os.close(root_fd)
    return {"accepted": accepted, "objects": seen, "decodedBytes": total}


def fetch_remote(request, root):
    expected = verify_snapshot(request, root)
    dispatch(request, True)
    env = environment(request["root"], False)
    env.update(request["environment"])
    # This helper's exec receives only provider-injected routing, with image ENV cleared.
    # Forward Git's proxy/CA keys, never ambient config, bypasses, loaders or credentials.
    for key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "GIT_SSL_CAINFO"):
        if os.environ.get(key): env[key] = os.environ[key]
    env.update({"GIT_DIR": request["root"] + "/metadata", "GIT_COMMON_DIR": request["root"] + "/metadata",
                "GIT_WORK_TREE": request["root"], "GIT_NO_REPLACE_OBJECTS": "1", "GIT_ATTR_NOSYSTEM": "1"})
    env.pop("GIT_OBJECT_DIRECTORY", None); env.pop("GIT_ALTERNATE_OBJECT_DIRECTORIES", None)
    command = [trusted("/usr/bin/git"), "-c", "fetch.unpackLimit=0", "-c", "transfer.unpackLimit=0", "-c", "maintenance.auto=false", "-c", "gc.auto=0",
               "fetch", "--no-tags", "--no-recurse-submodules", "--no-auto-maintenance", "--no-write-commit-graph", "--keep", request["url"], request["reference"]]
    stderr = os.open("fetch.stderr", os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=root)
    child = None
    try:
        child = subprocess.Popen(command, cwd=request["root"], env=env, preexec_fn=fetch_limits,
                                 stdout=subprocess.DEVNULL, stderr=stderr, start_new_session=True)
        while child.poll() is None:
            private_size(request["root"]); time.sleep(0.025)
        code = child.wait(); private_size(request["root"])
        os.lseek(stderr, 0, os.SEEK_SET); error = os.read(stderr, 100001)
        if len(error) > 100000: raise ValueError("fetch output bound")
        if code != 0: return {"exitCode": code, "stdout": "", "stderr": error.decode("utf-8", errors="replace")}
    finally:
        if child is not None and child.poll() is None:
            os.killpg(child.pid, signal.SIGKILL); child.wait()
        os.close(stderr)
    private = directory(root, "metadata")
    try:
        if read(private, "config", 4096)[0] != FETCH_CONFIG or inspect(private, "shallow") is not None or any(p.endswith(".promisor") for p in scan(private)):
            raise ValueError("incomplete private fetch")
        value = read(private, "FETCH_HEAD", 4096)[0]
        if len(value.splitlines()) != 1: raise ValueError("ambiguous fetched ref")
        accepted = value.split(b"\t", 1)[0].decode("ascii")
    finally: os.close(private)
    graph = validate_graph(request["root"], accepted)
    graph.update({"ownerDigest": expected["ownerDigest"], "binding": binding(request)})
    encoded = canonical(graph); write_new(root, "graph.json", encoded); private_size(request["root"])
    return {"exitCode": 0, "stdout": "Fetched and verified " + accepted + ".\n", "stderr": "", "accepted": accepted, "graphDigest": digest(encoded)}


def verify_snapshot(request, root):
    expected = request["expected"]
    if expected["version"] != 2 or expected["root"] != request["root"] or expected["workspace"] != request["workspace"] or expected["binding"] != binding(request) or expected["ownerDigest"] != digest(canonical(request["owner"])):
        raise ValueError("native fetch stage binding")
    if read(root, "snapshot.json", MAX_INDEX)[0] != canonical(expected): raise ValueError("snapshot changed")
    return expected


def graph_plan(request, root):
    expected = verify_snapshot(request, root)
    data = read(root, "graph.json", MAX_INDEX)[0]
    if digest(data) != request["graphDigest"]: raise ValueError("fetch graph binding")
    graph = json.loads(data)
    if graph["ownerDigest"] != expected["ownerDigest"] or graph["binding"] != binding(request) or graph["accepted"] != request["accepted"] or len(graph["objects"]) > FETCH_MAX_OBJECTS:
        raise ValueError("fetch graph identity")
    return expected, graph


def graph_object(root, oid, item):
    if not OID.fullmatch(oid) or item["compressedSize"] > FETCH_MAX_PACK or item["size"] > FETCH_MAX_OBJECT:
        raise ValueError("graph item bounds")
    compressed = read(root, "verified/" + oid[:2] + "/" + oid[2:], FETCH_MAX_PACK)[0]
    if len(compressed) != item["compressedSize"] or digest(compressed) != item["sha256"]: raise ValueError("graph file changed")
    decoder = zlib.decompressobj(); raw = decoder.decompress(compressed, FETCH_MAX_OBJECT + 128)
    header = item["kind"].encode() + b" " + str(item["size"]).encode() + b"\0"
    if decoder.unconsumed_tail or not decoder.eof or decoder.unused_data or len(raw) != len(header) + item["size"] or not raw.startswith(header) or hashlib.sha1(raw).hexdigest() != oid:
        raise ValueError("graph object changed")
    return compressed, raw


def transaction_names(request):
    nonce = digest(canonical(request["owner"]))[:32]
    return nonce, ".adam-fetch-" + nonce + ".before", ".adam-fetch-" + nonce + ".after"


def object_temp(oid, nonce):
    return "objects/" + oid[:2] + "/.adam-fetch-" + nonce + "-" + oid


def normalized_state(workspace, metadata, expected, new_objects, nonce, before, after):
    current = source_state(workspace, metadata)
    original = expected["state"]["git"]
    for name in ("FETCH_HEAD", before, after): current["git"].pop(name, None)
    if "FETCH_HEAD" in original: current["git"]["FETCH_HEAD"] = original["FETCH_HEAD"]
    for oid in new_objects:
        current["git"].pop("objects/" + oid[:2] + "/" + oid[2:], None)
        current["git"].pop(object_temp(oid, nonce), None)
        prefix = "objects/" + oid[:2] + "/"
        if prefix not in original: current["git"].pop(prefix, None)
    return current


def fetch_head(request):
    # Match a single explicit branch fetch. No source config or remote-provided display text.
    return (request["accepted"] + "\t\tbranch '" + request["reference"][11:] + "' of " + request["url"] + "\n").encode()


def unlink_owned(metadata, path, content, partial=False):
    if inspect(metadata, path) is None: return
    value, _ = read(metadata, path, max(len(content), 1))
    if value != content and not (partial and content.startswith(value)):
        raise ValueError("unknown transaction artifact")
    fd, name = parent(metadata, path)
    try: os.unlink(name, dir_fd=fd); os.fsync(fd)
    finally: os.close(fd)


def preflight_import(root, metadata, expected, graph, nonce, before, after):
    if inspect(metadata, before) is not None or inspect(metadata, after) is not None:
        raise ValueError("FETCH_HEAD artifact collision")
    new_objects = []
    for oid, item in sorted(graph["objects"].items()):
        compressed, raw = graph_object(root, oid, item)
        path = "objects/" + oid[:2] + "/" + oid[2:]
        if inspect(metadata, object_temp(oid, nonce)) is not None:
            raise ValueError("object artifact collision")
        if inspect(metadata, path) is None:
            new_objects.append(oid)
        else:
            # Existing loose objects may use different compression, but must be identical objects.
            data = read(metadata, path, FETCH_MAX_PACK)[0]
            decoder = zlib.decompressobj(); decoded = decoder.decompress(data, FETCH_MAX_OBJECT + 128)
            if decoder.unconsumed_tail or not decoder.eof or decoder.unused_data or decoded != raw:
                raise ValueError("existing object collision")
    return new_objects


def clean_import(root, metadata, expected, graph, new_objects, nonce, committed):
    for oid in new_objects:
        if oid not in graph["objects"] or "objects/" + oid[:2] + "/" + oid[2:] in expected["state"]["git"]:
            raise ValueError("object ownership")
        compressed, _ = graph_object(root, oid, graph["objects"][oid])
        unlink_owned(metadata, object_temp(oid, nonce), compressed, True)
        path = "objects/" + oid[:2] + "/" + oid[2:]
        if committed:
            if read(metadata, path, FETCH_MAX_PACK)[0] != compressed: raise ValueError("committed object changed")
        else: unlink_owned(metadata, path, compressed)
    if not committed:
        for prefix in sorted({oid[:2] for oid in new_objects}):
            path = "objects/" + prefix
            if path + "/" not in expected["state"]["git"] and inspect(metadata, path) is not None:
                fd, name = parent(metadata, path)
                try: os.rmdir(name, dir_fd=fd); os.fsync(fd)
                finally: os.close(fd)


def apply_fetch(request, root, workspace, metadata):
    expected, graph = graph_plan(request, root)
    if inspect(root, "apply.jsonl") is not None: raise ValueError("import already started; reconcile original operation")
    nonce, before, after = transaction_names(request)
    try:
        if source_chain(request, workspace, metadata) != expected["sourceChain"] or source_state(workspace, metadata) != expected["state"]:
            return {"state": "refused_before_write"}
        new_objects = preflight_import(root, metadata, expected, graph, nonce, before, after)
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source path changed")
    except Exception:
        # Every operation above is read-only; even unsupported concurrent source drift
        # can be positively refused before the first WAL/source write.
        return {"state": "refused_before_write"}
    header = {"owner": request["owner"], "expected": expected, "accepted": request["accepted"],
              "graphDigest": request["graphDigest"], "newObjects": new_objects}
    # The durable header is the intent for these exact previously absent object files/directories.
    journal = Journal(request["root"], header)
    try:
        for oid in new_objects:
            ensure(metadata, "objects/" + oid[:2])
            compressed, _ = graph_object(root, oid, graph["objects"][oid])
            temporary = object_temp(oid, nonce)
            write_new(metadata, temporary, compressed, 0o444)
            rename(metadata, temporary, "objects/" + oid[:2] + "/" + oid[2:])
        journal.append({"record": "afterIntent"})
        write_new(metadata, after, fetch_head(request))
        signature = read(metadata, after, 128 * 1024)[1]
        journal.append({"record": "afterComplete", "identity": signature})
        actions = []
        original = expected["state"]["git"].get("FETCH_HEAD")
        if original is not None: actions.append(("FETCH_HEAD", before, original))
        actions.append((after, "FETCH_HEAD", signature))
        for number, (source, destination, signature) in enumerate(actions):
            journal.append({"record": "intent", "number": number, "source": source, "destination": destination, "identity": signature})
            if not signature_matches(metadata, source, signature): raise ValueError("FETCH_HEAD source changed")
            rename(metadata, source, destination)
            journal.append({"record": "complete", "number": number})
        if source_chain(request, workspace, metadata) != expected["sourceChain"] or normalized_state(workspace, metadata, expected, new_objects, nonce, before, after) != expected["state"]:
            raise ValueError("source changed during import")
        journal.append({"record": "committed"})
        clean_import(root, metadata, expected, graph, new_objects, nonce, True)
        if original is not None:
            if not signature_matches(metadata, before, original): raise ValueError("FETCH_HEAD backup changed")
            unlink_owned(metadata, before, read(root, "original-fetch-head", 128 * 1024)[0])
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source changed during finalization")
        return {"state": "committed", "sha": request["accepted"]}
    finally: journal.close()


def repair_fetch(request, root, workspace, metadata):
    expected, graph = graph_plan(request, root)
    if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("unknown source directory identity")
    nonce, before, after = transaction_names(request)
    if inspect(root, "apply.jsonl") is None:
        # The apply process may have failed before creating its durable intent. No source effect
        # is permitted before that intent; still require the original exact fingerprint.
        if source_state(workspace, metadata) != expected["state"]: raise ValueError("unknown pre-journal outcome")
        return {"state": "repaired"}
    data = read(root, "apply.jsonl", MAX_WAL)[0]
    if not data.endswith(b"\n"): raise ValueError("torn fetch journal")
    records = [json.loads(line) for line in data.splitlines()]
    original = expected["state"]["git"].get("FETCH_HEAD")
    header = records[0] if records else {}
    new_objects = header.get("newObjects", [])
    if len(set(new_objects)) != len(new_objects) or new_objects != sorted(new_objects) or any(oid not in graph["objects"] for oid in new_objects):
        raise ValueError("import intent")
    if header != {"record": "header", "owner": request["owner"], "expected": expected, "accepted": request["accepted"], "graphDigest": request["graphDigest"], "newObjects": new_objects}:
        raise ValueError("fetch journal binding")
    if any("objects/" + oid[:2] + "/" + oid[2:] in expected["state"]["git"] for oid in new_objects):
        raise ValueError("import ownership")
    actions = []; completed = set(); repaired = set(); repairing = None
    signature = None; after_intent = False; committed = False; rolled_back = False
    expected_actions = []
    if original is not None: expected_actions.append(("FETCH_HEAD", before, original))
    for record in records[1:]:
        kind = record.get("record")
        if committed or rolled_back: raise ValueError("record after settlement")
        if record == {"record": "afterIntent"} and not after_intent and not actions:
            after_intent = True
        elif kind == "afterComplete" and after_intent and signature is None and not actions and set(record) == {"record", "identity"}:
            signature = record["identity"]
            if signature["size"] != len(fetch_head(request)) or signature["sha256"] != digest(fetch_head(request)):
                raise ValueError("FETCH_HEAD content intent")
            expected_actions.append((after, "FETCH_HEAD", signature))
        elif kind == "intent" and signature is not None and not repaired and repairing is None:
            number = len(actions)
            if number >= len(expected_actions) or len(completed) != number: raise ValueError("rename order")
            source, destination, actual = expected_actions[number]
            if record != {"record": kind, "number": number, "source": source, "destination": destination, "identity": actual}:
                raise ValueError("rename intent")
            actions.append(record)
        elif actions and record == {"record": "complete", "number": len(actions) - 1} and record["number"] not in completed and repairing is None:
            completed.add(record["number"])
        elif record == {"record": "committed"} and signature is not None and len(actions) == len(expected_actions) == len(completed) and not repaired and repairing is None:
            committed = True
        elif actions and record == {"record": "repairIntent", "number": len(actions) - len(repaired) - 1} and repairing is None:
            repairing = record["number"]
        elif repairing is not None and record == {"record": "repairComplete", "number": repairing}:
            repaired.add(repairing); repairing = None
        elif record == {"record": "rolledBack"} and len(repaired) == len(actions) and repairing is None:
            rolled_back = True
        else: raise ValueError("fetch journal record")
    if committed:
        if not signature_matches(metadata, "FETCH_HEAD", signature): raise ValueError("committed FETCH_HEAD changed")
        clean_import(root, metadata, expected, graph, new_objects, nonce, True)
        if normalized_state(workspace, metadata, expected, new_objects, nonce, before, after) != expected["state"]:
            raise ValueError("committed source changed")
        if original is not None and inspect(metadata, before) is not None:
            if not signature_matches(metadata, before, original): raise ValueError("backup changed")
            unlink_owned(metadata, before, read(root, "original-fetch-head", 128 * 1024)[0])
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source changed during repair")
        return {"state": "repaired", "sha": request["accepted"]}
    journal = object.__new__(Journal)
    journal.fd = os.open("apply.jsonl", os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW, dir_fd=root)
    try:
        for record in reversed(actions):
            number = record["number"]
            if number in repaired: continue
            if repairing != number: journal.append({"record": "repairIntent", "number": number})
            source, destination = record["source"], record["destination"]
            if signature_matches(metadata, source, record["identity"]) and inspect(metadata, destination) is None: pass
            elif signature_matches(metadata, destination, record["identity"]) and inspect(metadata, source) is None:
                rename(metadata, destination, source)
            else: raise ValueError("unknown FETCH_HEAD rename outcome")
            journal.append({"record": "repairComplete", "number": number})
            repaired.add(number); repairing = None
        if original is None:
            if inspect(metadata, "FETCH_HEAD") is not None: raise ValueError("unexpected FETCH_HEAD")
        elif not signature_matches(metadata, "FETCH_HEAD", original): raise ValueError("original FETCH_HEAD changed")
        if inspect(metadata, before) is not None: raise ValueError("unrepaired backup")
        if inspect(metadata, after) is not None:
            if not after_intent: raise ValueError("unowned FETCH_HEAD artifact")
            if signature is not None and not signature_matches(metadata, after, signature): raise ValueError("changed FETCH_HEAD artifact")
            unlink_owned(metadata, after, fetch_head(request), signature is None)
        clean_import(root, metadata, expected, graph, new_objects, nonce, False)
        if source_chain(request, workspace, metadata) != expected["sourceChain"] or source_state(workspace, metadata) != expected["state"]: raise ValueError("repaired source changed")
        if not rolled_back: journal.append({"record": "rolledBack"})
        return {"state": "repaired"}
    finally: journal.close()


def main():
    request = json.loads(sys.stdin.buffer.read(MAX_WAL + 1))
    if len(canonical(request)) > MAX_WAL: raise ValueError("request bound")
    root_path, workspace_path = request["root"], request["workspace"]
    if (not root_path.startswith("/") or not workspace_path.startswith("/") or
        os.path.commonpath((os.path.realpath(root_path), os.path.realpath(workspace_path))) == os.path.realpath(workspace_path) or
        not isinstance(request["owner"], dict) or len(canonical(request["owner"])) > 16384 or
        not re.fullmatch(r"https://github\.com/[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9_.-]+\.git", request["url"]) or
        not request["reference"].startswith("refs/heads/") or len(request["reference"].encode()) > 256 or
        request["reference"].endswith(("/", ".")) or ".." in request["reference"] or "@{" in request["reference"] or
        any(ord(c) <= 32 or ord(c) == 127 or c in "~^:?*[\\" for c in request["reference"]) or
        any(not p or p.startswith(".") or p.endswith(".lock") for p in request["reference"].split("/"))):
        raise ValueError("fetch scope")
    if request["action"] == "snapshot":
        os.mkdir(root_path, 0o700)
        parent_fd = os.open(os.path.dirname(root_path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try: os.fsync(parent_fd)
        finally: os.close(parent_fd)
    root = os.open(root_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    lock = os.open("state.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=root)
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        action = request["action"]
        if action == "fetch": result = fetch_remote(request, root)
        elif action in ("snapshot", "apply", "repair"):
            try: source_fds, workspace, metadata = open_source(request)
            except Exception:
                # A new apply cannot have source effects before its WAL exists. An
                # uncertain prior apply/repair never gets this positive refusal.
                if action != "apply" or inspect(root, "apply.jsonl") is not None: raise
                verify_snapshot(request, root)
                result = {"state": "refused_before_write"}
            else:
                try:
                    if action == "snapshot": result = {"state": "snapshotted", "stage": snapshot_fetch(request, root, workspace, metadata)}
                    elif action == "apply": result = apply_fetch(request, root, workspace, metadata)
                    else: result = repair_fetch(request, root, workspace, metadata)
                finally:
                    for fd in reversed(source_fds): os.close(fd)
        else: raise ValueError("fetch action")
        sys.stdout.write(json.dumps(result, separators=(",", ":")))
    finally: os.close(lock); os.close(root)


if __name__ == "__main__":
    try: main()
    except Exception:
        sys.stderr.write("Private Git fetch could not be verified.\n")
        sys.exit(71)
