"""One exclusive-writer fast-forward transaction. Trusted common/fetch definitions precede this file."""
import copy

_fetch_binding = binding


def binding(request, chain=None):
    return {**_fetch_binding(request, chain), "operation": "pull",
            "argv": ["git", "pull", "--ff-only", request["url"], request["reference"]]}


def pull_snapshot(request, root, workspace, metadata):
    stage = snapshot_fetch(request, root, workspace, metadata)
    head = read(metadata, "HEAD", 4096)[0]
    if head != ("ref: " + request["reference"] + "\n").encode():
        raise ValueError("pull requires the exact checked-out branch")
    old = read(metadata, request["reference"], 4096)[0].decode().strip()
    private = directory(root, "metadata")
    try:
        os.unlink("HEAD", dir_fd=private)
        for path in stage["state"]["git"]:
            if not path.endswith("/") and (path in ("HEAD", "index") or path.startswith(("objects/", "refs/"))):
                copy_regular(metadata, path, private, path)
    finally: os.close(private)
    verify_head_objects(request["root"], old)
    tracked = entries(request["root"])
    if tracked != entries(request["root"], True): raise ValueError("staged changes")
    flags = git(request["root"], "ls-files", "-v", "-z")
    if any(not row.startswith(b"H ") for row in flags.split(b"\0")[:-1]):
        raise ValueError("hidden index flags")
    if any(path.rstrip("/").rsplit("/", 1)[-1].lower() == ".gitattributes" for path in stage["state"]["files"]) or inspect(metadata, "info/attributes") is not None:
        raise ValueError("checkout attributes unsupported")
    total = 0
    for path, item in tracked.items():
        body, signature = read(workspace, path, MAX_BLOB)
        total += len(body)
        if total > MAX_BYTES or signature["mode"] & 0o111 or body != verified_object(request["root"], item["oid"], "blob", MAX_BLOB):
            raise ValueError("dirty or unsupported worktree")
    if source_chain(request, workspace, metadata) != stage["sourceChain"] or source_state(workspace, metadata) != stage["state"]:
        raise ValueError("source changed during snapshot")
    if pull_inventory(workspace, metadata) != stage["state"]: raise ValueError("pull inventory bound")
    write_new(root, "original-index", read(metadata, "index", MAX_INDEX)[0])
    stage.update({"version": 3, "headOid": old, "tracked": tracked})
    data = canonical(stage)
    if len(data) > MAX_INDEX: raise ValueError("pull stage bound")
    fd = os.open("snapshot.json", os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, dir_fd=root)
    with os.fdopen(fd, "wb") as out:
        out.write(data); out.flush(); os.fsync(out.fileno())
    private_size(request["root"])
    return stage


def verify_snapshot(request, root):
    expected = request["expected"]
    if expected["version"] != 3 or expected["root"] != request["root"] or expected["workspace"] != request["workspace"] or expected["binding"] != binding(request) or expected["ownerDigest"] != digest(canonical(request["owner"])):
        raise ValueError("native pull stage binding")
    if read(root, "snapshot.json", MAX_INDEX)[0] != canonical(expected): raise ValueError("pull snapshot changed")
    return expected


def pull_tree(root, graph, accepted):
    def body(oid, kind):
        item = graph["objects"][oid]
        if item["kind"] != kind: raise ValueError("pull graph kind")
        return graph_object(root, oid, item)[1].split(b"\0", 1)[1]
    commit = body(accepted, "commit")
    trees = [line[5:].decode("ascii") for line in commit.split(b"\n\n", 1)[0].splitlines() if line.startswith(b"tree ")]
    if len(trees) != 1: raise ValueError("pull commit tree")
    pending = [(trees[0], "", 0)]; tracked = {}; total = 0
    while pending:
        oid, prefix, depth = pending.pop()
        if depth > FETCH_MAX_DEPTH: raise ValueError("pull tree depth")
        tree = body(oid, "tree"); offset = 0
        while offset < len(tree):
            separator = tree.find(b" ", offset); end = tree.find(b"\0", separator + 1)
            if separator < offset or end < 0 or end + 21 > len(tree): raise ValueError("pull tree entry")
            mode, raw = tree[offset:separator], tree[separator + 1:end]
            name = safe_path(raw); path = safe_path((prefix + name).encode())
            if "/" in name or name.lower() == ".gitattributes": raise ValueError("pull attributes or name")
            child = tree[end + 1:end + 21].hex()
            if mode == b"40000": pending.append((child, path + "/", depth + 1))
            elif mode == b"100644":
                value = body(child, "blob"); total += len(value)
                if path in tracked or len(tracked) >= MAX_FILES or len(value) > MAX_BLOB or total > MAX_BYTES:
                    raise ValueError("pull worktree bound")
                tracked[path] = {"path": path, "mode": "100644", "oid": child}
            else: raise ValueError("pull supports only regular100644 trees")
            offset = end + 21
    return tracked


def pull_index(tracked):
    data = b"DIRC" + struct.pack(">II", 2, len(tracked))
    for path, item in sorted(tracked.items(), key=lambda row: row[0].encode()):
        name = path.encode()
        entry = struct.pack(">10I20sH", 0, 0, 0, 0, 0, 0, 0o100644, 0, 0, 0, bytes.fromhex(item["oid"]), min(len(name), 0xfff)) + name + b"\0"
        data += entry + b"\0" * ((-len(entry)) % 8)
        if len(data) > MAX_INDEX - 20: raise ValueError("pull index bound")
    data += hashlib.sha1(data).digest()
    index_format(data)
    return data


def pull_plan(request, root):
    expected, graph = graph_plan(request, root)
    old = expected["headOid"]
    if graph["objects"].get(old, {}).get("kind") != "commit": raise ValueError("non-fast-forward pull")
    tracked = pull_tree(root, graph, request["accepted"])
    previous = expected["tracked"]; state = expected["state"]; actions = []; directories = set()
    def add(scope, path, before, content, mode=0o644):
        parts(path)
        actions.append({"scope": scope, "path": path, "before": before, "content": content, "mode": mode, "directory": False})
    def parents(scope, path):
        paths = path.split("/")[:-1]
        for end in range(1, len(paths) + 1):
            value = "/".join(paths[:end]); key = (scope, value)
            if value in state[scope]: raise ValueError("file/directory transition")
            if value + "/" not in state[scope] and key not in directories:
                directories.add(key)
                actions.append({"scope": scope, "path": value, "before": None, "content": None, "mode": 0o755 if scope == "files" else 0o700, "directory": True})
    for oid, item in sorted(graph["objects"].items()):
        compressed, raw = graph_object(root, oid, item)
        path = "objects/" + oid[:2] + "/" + oid[2:]
        if path not in state["git"]:
            parents("git", path); add("git", path, None, {"object": oid}, 0o444)
        else:
            # Snapshot bytes were copied privately; independently validate an existing object.
            private = directory(root, "metadata")
            try: existing = read(private, path, FETCH_MAX_PACK)[0]
            finally: os.close(private)
            decoder = zlib.decompressobj(); decoded = decoder.decompress(existing, FETCH_MAX_OBJECT + 128)
            if decoder.unconsumed_tail or not decoder.eof or decoder.unused_data or decoded != raw: raise ValueError("existing object mismatch")
    add("git", "FETCH_HEAD", state["git"].get("FETCH_HEAD"), {"fetchHead": True}, 0o600)
    for path in sorted(set(previous) | set(tracked)):
        if previous.get(path) == tracked.get(path): continue
        if path + "/" in state["files"] or path not in previous and path in state["files"]:
            raise ValueError("untracked collision or directory transition")
        if path in tracked:
            parents("files", path)
        add("files", path, state["files"].get(path), {"blob": tracked[path]["oid"]} if path in tracked else None,
            state["files"][path]["mode"] if path in previous else 0o644)
    if tracked != previous:
        write_new(root, "new-index", pull_index(tracked))
        add("git", "index", state["git"]["index"], {"index": True}, state["git"]["index"]["mode"])
    if request["accepted"] != old:
        add("git", request["reference"], state["git"][request["reference"]], {"reference": True}, state["git"][request["reference"]]["mode"])
    nonce = digest(canonical(request["owner"]))[:32]
    targets = {(action["scope"], action["path"]) for action in actions}
    artifacts = set()
    # The intermediate source includes originals retained as backups as well as
    # every new body. Refuse before writing if even that known peak cannot fit
    # the same complete inventory used for exact recovery.
    peak_bytes = sum(value["size"] for scope in ("files", "git") for value in state[scope].values() if isinstance(value, dict))
    peak_entries = len(state["files"]) + len(state["git"]) + 1
    for number, action in enumerate(actions):
        parent_path = action["path"].rsplit("/", 1)[0] + "/" if "/" in action["path"] else ""
        action["contentDigest"] = digest(pull_content(request, root, graph, action)) if action["content"] is not None else None
        if action["content"] is not None: peak_bytes += len(pull_content(request, root, graph, action))
        if action["directory"] or action["content"] is not None: peak_entries += 1
        action.update({"temporary": parent_path + ".adam-pull-" + nonce + "-" + str(number) + ".after",
                       "backup": parent_path + ".adam-pull-" + nonce + "-" + str(number) + ".before"})
        if any(name in state[action["scope"]] or name + "/" in state[action["scope"]] for name in (action["temporary"], action["backup"])):
            raise ValueError("pull artifact collision")
        for name in (action["temporary"], action["backup"]):
            coordinate = (action["scope"], name)
            if coordinate in targets or coordinate in artifacts: raise ValueError("pull plan path collision")
            artifacts.add(coordinate)
    if peak_bytes > MAX_METADATA or peak_entries > 30000: raise ValueError("pull recovery inventory bound")
    plan = {"owner": request["owner"], "expected": expected, "accepted": request["accepted"], "graphDigest": request["graphDigest"], "actions": actions}
    data = canonical(plan)
    if len(data) > MAX_WAL // 2 or len(actions) > 30000: raise ValueError("pull plan bound")
    write_new(root, "pull-plan.json", data)
    private_size(request["root"])
    return plan


def pull_content(request, root, graph, action):
    content = action["content"]
    if content is None: return None
    if "object" in content: return graph_object(root, content["object"], graph["objects"][content["object"]])[0]
    if "blob" in content:
        item = graph["objects"][content["blob"]]
        if item["kind"] != "blob": raise ValueError("pull blob kind")
        return graph_object(root, content["blob"], item)[1].split(b"\0", 1)[1]
    if content == {"fetchHead": True}: return fetch_head(request)
    if content == {"index": True}: return read(root, "new-index", MAX_INDEX)[0]
    if content == {"reference": True}: return (request["accepted"] + "\n").encode()
    raise ValueError("pull content")


def pull_item(fd, path, directory_item=False):
    info = inspect(fd, path)
    if info is None: return None
    if directory_item:
        if not stat.S_ISDIR(info.st_mode): raise ValueError("pull directory type")
        return [identity(info), stat.S_IMODE(info.st_mode)]
    return read(fd, path, FETCH_MAX_PACK)[1]


def pull_inventory(workspace, metadata):
    # Unlike source_state this can inspect a known intermediate index/ref rename.
    files = scan(workspace, content=True)
    files = {key: value for key, value in files.items() if key != ".git/" and not key.startswith(".git/")}
    return {"workspace": identity(os.fstat(workspace)), "metadata": identity(os.fstat(metadata)), "files": files, "git": scan(metadata, content=True)}


PULL_PHASES = ("prepareIntent", "prepared", "backupIntent", "backed", "installIntent", "installed", "complete")


def pull_records(request, root, plan):
    data = read(root, "apply.jsonl", MAX_WAL)[0]
    if not data.endswith(b"\n"): raise ValueError("torn pull WAL")
    records = [json.loads(line) for line in data.splitlines()]
    header = {"record": "header", "owner": request["owner"], "planDigest": digest(canonical(plan))}
    if not records or records[0] != header: raise ValueError("pull WAL owner/plan")
    progress = [{"phase": 0, "signature": None} for _ in plan["actions"]]; number = 0; committed = False
    for record in records[1:]:
        if committed: raise ValueError("record after pull commit")
        if record == {"record": "committed"} and number == len(progress):
            committed = True; continue
        if number >= len(progress): raise ValueError("pull WAL action count")
        current = progress[number]; phase = current["phase"]
        expected = {"record": PULL_PHASES[phase], "number": number}
        if phase == 1:
            if set(record) != {"record", "number", "signature"}: raise ValueError("pull preparation record")
            expected["signature"] = record["signature"]
            current["signature"] = record["signature"]
        if record != expected: raise ValueError("pull WAL action order")
        current["phase"] += 1
        if current["phase"] == len(PULL_PHASES): number += 1
    return progress, committed


def pull_validate(request, root, workspace, metadata, plan, graph, progress, committed):
    if source_chain(request, workspace, metadata) != plan["expected"]["sourceChain"]:
        raise ValueError("pull source chain changed")
    projected = copy.deepcopy(plan["expected"]["state"])
    for action, current in zip(plan["actions"], progress):
        scope = action["scope"]; fd = workspace if scope == "files" else metadata
        path = action["path"]; key = path + "/" if action["directory"] else path
        temporary = action["temporary"]; backup = action["backup"]
        actual = pull_item(fd, path, action["directory"])
        temp = pull_item(fd, temporary, action["directory"])
        saved = pull_item(fd, backup)
        phase = current["phase"]; signature = current["signature"]; before = action["before"]
        new = action["directory"] or action["content"] is not None
        if phase < 2:
            # A created artifact without a durable inode receipt is unknown, never adopted.
            if temp is not None or saved is not None or actual != before: raise ValueError("unknown pull preparation")
            continue
        if new:
            body = pull_content(request, root, graph, action)
            if not action["directory"] and digest(body) != action["contentDigest"]: raise ValueError("pull content changed")
            if action["directory"]:
                if not isinstance(signature, list) or len(signature) != 2 or signature[1] != action["mode"]: raise ValueError("pull directory receipt")
            elif not isinstance(signature, dict) or signature.get("size") != len(body) or signature.get("sha256") != digest(body) or signature.get("mode") != action["mode"]:
                raise ValueError("pull staged bytes")
        elif signature is not None: raise ValueError("pull delete receipt")
        backed = before is not None and phase >= 3 and saved == before
        installed = new and phase >= 5 and actual == signature and temp is None
        if saved is not None and (not backed or committed and before is None): raise ValueError("foreign pull backup")
        if before is not None and not backed and not (committed and installed or committed and not new):
            if saved is not None or actual != before: raise ValueError("pull original changed")
        if backed: projected[scope][backup] = before
        if installed: projected[scope][key] = signature
        elif backed or before is None or not new and phase >= 6: projected[scope].pop(key, None)
        if new and not installed:
            if temp != signature: raise ValueError("pull prepared artifact changed")
            projected[scope][temporary + "/" if action["directory"] else temporary] = signature
        elif temp is not None: raise ValueError("unexpected pull artifact")
        if phase >= 6 and (new and not installed or not new and actual is not None): raise ValueError("pull install incomplete")
    if pull_inventory(workspace, metadata) != projected: raise ValueError("unrelated or intermediate pull state changed")


def pull_load_plan(request, root):
    expected, graph = graph_plan(request, root)
    data = read(root, "pull-plan.json", MAX_WAL // 2)[0]; plan = json.loads(data)
    if plan["owner"] != request["owner"] or plan["expected"] != expected or plan["accepted"] != request["accepted"] or plan["graphDigest"] != request["graphDigest"]:
        raise ValueError("pull plan binding")
    for action in plan["actions"]:
        if action["content"] is not None and digest(pull_content(request, root, graph, action)) != action["contentDigest"]:
            raise ValueError("pull planned bytes changed")
    return plan, graph


def pull_resume(request, root, workspace, metadata, plan, graph):
    progress, committed = pull_records(request, root, plan)
    pull_validate(request, root, workspace, metadata, plan, graph, progress, committed)
    journal = object.__new__(Journal)
    journal.fd = os.open("apply.jsonl", os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW, dir_fd=root)
    try:
        if not committed:
            for number, (action, current) in enumerate(zip(plan["actions"], progress)):
                fd = workspace if action["scope"] == "files" else metadata
                new = action["directory"] or action["content"] is not None
                while current["phase"] < len(PULL_PHASES):
                    phase = current["phase"]
                    # The native lease excludes other writers. Full unrelated-state CAS is
                    # checked on entry and before commit; each source effect checks its own
                    # exact identities here, avoiding a complete tree scan for every record.
                    if source_chain(request, workspace, metadata) != plan["expected"]["sourceChain"]:
                        raise ValueError("pull source chain changed")
                    record = {"record": PULL_PHASES[phase], "number": number}
                    if phase == 1:
                        if new:
                            if inspect(fd, action["temporary"]) is not None: raise ValueError("unknown staged pull artifact")
                            if action["directory"]:
                                parent_fd, name = parent(fd, action["temporary"])
                                try:
                                    os.mkdir(name, action["mode"], dir_fd=parent_fd)
                                    child = directory(parent_fd, name)
                                    try: os.fchmod(child, action["mode"]); os.fsync(child)
                                    finally: os.close(child)
                                    os.fsync(parent_fd)
                                finally: os.close(parent_fd)
                            else:
                                body = pull_content(request, root, graph, action)
                                if digest(body) != action["contentDigest"]: raise ValueError("pull content changed")
                                write_new(fd, action["temporary"], body, action["mode"])
                            current["signature"] = pull_item(fd, action["temporary"], action["directory"])
                        record["signature"] = current["signature"]
                    elif phase == 3 and action["before"] is not None:
                        if pull_item(fd, action["backup"]) is None:
                            if pull_item(fd, action["path"]) != action["before"]: raise ValueError("pull original changed")
                            rename(fd, action["path"], action["backup"])
                        elif pull_item(fd, action["backup"]) != action["before"] or inspect(fd, action["path"]) is not None:
                            raise ValueError("unknown pull backup")
                    elif phase == 5 and new:
                        if pull_item(fd, action["temporary"], action["directory"]) is not None:
                            if pull_item(fd, action["temporary"], action["directory"]) != current["signature"] or inspect(fd, action["path"]) is not None:
                                raise ValueError("pull prepared identity changed")
                            rename(fd, action["temporary"], action["path"])
                        elif pull_item(fd, action["path"], action["directory"]) != current["signature"]:
                            raise ValueError("unknown pull install")
                    journal.append(record); current["phase"] += 1
            pull_validate(request, root, workspace, metadata, plan, graph, progress, False)
            journal.append({"record": "committed"}); committed = True
        for action in plan["actions"]:
            fd = workspace if action["scope"] == "files" else metadata
            if inspect(fd, action["backup"]) is not None:
                if pull_item(fd, action["backup"]) != action["before"]: raise ValueError("pull backup replaced")
                parent_fd, name = parent(fd, action["backup"])
                try: os.unlink(name, dir_fd=parent_fd); os.fsync(parent_fd)
                finally: os.close(parent_fd)
        pull_validate(request, root, workspace, metadata, plan, graph, progress, committed)
        return {"state": "committed", "sha": request["accepted"]}
    finally: journal.close()


def apply_pull(request, root, workspace, metadata):
    plan, graph = pull_load_plan(request, root)
    if inspect(root, "apply.jsonl") is not None: raise ValueError("pull already started; reconcile exact owner")
    try:
        if source_chain(request, workspace, metadata) != plan["expected"]["sourceChain"] or source_state(workspace, metadata) != plan["expected"]["state"]:
            return {"state": "refused_before_write"}
    except Exception:
        return {"state": "refused_before_write"}
    # No source effect precedes the fsynced exact owner/plan intent.
    journal = Journal(request["root"], {"owner": request["owner"], "planDigest": digest(canonical(plan))})
    journal.close()
    return pull_resume(request, root, workspace, metadata, plan, graph)


def repair_pull(request, root, workspace, metadata):
    plan, graph = pull_load_plan(request, root)
    if inspect(root, "apply.jsonl") is None:
        if source_chain(request, workspace, metadata) != plan["expected"]["sourceChain"] or source_state(workspace, metadata) != plan["expected"]["state"]:
            raise ValueError("unknown pre-WAL pull outcome")
    else: pull_resume(request, root, workspace, metadata, plan, graph)
    return {"state": "repaired", "sha": request["accepted"]}


def pull_main():
    request = json.loads(sys.stdin.buffer.read(MAX_WAL + 1))
    if len(canonical(request)) > MAX_WAL: raise ValueError("pull request bound")
    root_path = request["root"]; control = request["control"]
    if (not root_path.startswith("/") or not request["workspace"].startswith("/") or
        os.path.commonpath((os.path.realpath(root_path), os.path.realpath(request["workspace"]))) == os.path.realpath(request["workspace"]) or
        not re.fullmatch(r"https://github\.com/[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9_.-]+\.git", request["url"]) or
        not isinstance(request["owner"], dict) or len(canonical(request["owner"])) > 16384 or
        not request["reference"].startswith("refs/heads/") or len(request["reference"].encode()) > 256 or
        request["reference"].endswith(("/", ".")) or ".." in request["reference"] or "@{" in request["reference"] or
        any(ord(c) <= 32 or ord(c) == 127 or c in "~^:?*[\\" for c in request["reference"]) or
        any(not part or part.startswith(".") or part.endswith(".lock") for part in request["reference"].split("/")) or
        request["dispatch"] != control + "/fetch-dispatch/" + "/".join(request[key].encode().hex() for key in ("session", "tool", "call"))):
        raise ValueError("pull scope")
    action = request["action"]
    if action == "snapshot":
        os.mkdir(root_path, 0o700)
        fd = os.open(os.path.dirname(root_path), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try: os.fsync(fd)
        finally: os.close(fd)
    root = os.open(root_path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    lock = os.open("state.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=root)
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        if action == "fetch":
            result = fetch_remote(request, root)
            if result["exitCode"] == 0:
                request.update({"accepted": result["accepted"], "graphDigest": result["graphDigest"]})
                pull_plan(request, root)
                result["stdout"] = "Verified fast-forward pull to " + result["accepted"] + ".\n"
        elif action in ("snapshot", "apply", "repair"):
            try: fds, workspace, metadata = open_source(request)
            except Exception:
                if action != "apply" or inspect(root, "apply.jsonl") is not None: raise
                verify_snapshot(request, root); result = {"state": "refused_before_write"}
            else:
                try:
                    if action == "snapshot": result = {"state": "snapshotted", "stage": pull_snapshot(request, root, workspace, metadata)}
                    elif action == "apply": result = apply_pull(request, root, workspace, metadata)
                    else: result = repair_pull(request, root, workspace, metadata)
                finally:
                    for fd in reversed(fds): os.close(fd)
        else: raise ValueError("pull action")
        sys.stdout.write(json.dumps(result, separators=(",", ":")))
    finally: os.close(lock); os.close(root)


def pull_entry():
    try: pull_main()
    except Exception:
        sys.stderr.write("Private Git pull could not be verified; reconcile its original owner.\n")
        sys.exit(71)
