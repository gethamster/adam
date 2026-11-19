"""Signed-commit-specific snapshot, object plan and branch transaction. Shared primitives are prepended by the native caller."""

def signed_binding(request, chain=None):
    owner = request["owner"]
    return {"parentScope": owner["parentScope"], "session": owner["session"],
            "tool": owner["tool"], "call": owner["call"], "workspace": request["workspace"],
            "sourceRelative": request["sourceRelative"], "sourceChain": request["expected"]["sourceChain"] if chain is None else chain,
            "repository": request["signedInput"]["repository"], "branch": request["branch"],
            "inputDigest": digest(canonical(request["signedInput"]))}


def signed_dispatch(request, action, chain=None):
    control = request["control"]
    relative = request["dispatch"][len(control) + 1:]
    owner = request["owner"]
    coordinates = [owner[key].encode().hex() for key in ("session", "tool", "call")]
    if request["dispatch"] != control + "/signed-dispatch/" + "/".join(coordinates): raise ValueError("dispatch scope")
    count = 0
    for _, dirs, files in os.walk(control + "/signed-dispatch", followlinks=False):
        count += len(dirs) + len(files)
        if count >= 4096: raise ValueError("dispatch record bound")
    fd = os.open(control, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        existing = inspect(fd, relative) is not None
        if not existing:
            if action == "check": return {"state": "checked"}
            if action != "bind": raise ValueError("missing signed dispatch")
            # Only this native operation creates a new record. A pre-existing old
            # directory with no binding cannot silently acquire new authority.
            ensure(fd, relative)
        leaf = directory(fd, relative)
        try:
            if inspect(leaf, "publication-requested") is not None: raise ValueError("publication may have started")
            if existing and inspect(leaf, "binding.json") is None: raise ValueError("unbound signed dispatch")
            if action == "check": return {"state": "checked"}
            data = canonical(signed_binding(request, chain))
            if existing:
                if read(leaf, "binding.json", 32768)[0] != data: raise ValueError("signed call changed")
            else: write_new(leaf, "binding.json", data)
            if action == "publish": write_new(leaf, "publication-requested", b"publication may have started\n")
            elif action != "bind": raise ValueError("dispatch action")
            return {"state": "requested" if action == "publish" else "bound"}
        finally: os.close(leaf)
    finally: os.close(fd)


def snapshot(request, root, workspace, metadata):
    chain = source_chain(request, workspace, metadata)
    signed_dispatch(request, "bind", chain)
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
        if source_chain(request, workspace, metadata) != chain: raise ValueError("source path changed")
        stage = {"version": 2, "root": root_path, "workspace": request["workspace"], "sourceChain": chain, "binding": signed_binding(request, chain), "worktree": root_path + "/worktree", "metadata": root_path + "/metadata", "index": root_path + "/metadata/index", "gitExecPath": execution, "headRef": reference, "headOid": head_oid, "indexTreeOid": tree, "indexSignature": index_signature, "referenceSignature": reference_signature, "fingerprint": fingerprint, "tracked": list(all_tracked.values()), "ownerDigest": digest(canonical(request["owner"]))}
        if len(canonical(stage)) > MAX_INDEX:
            raise ValueError("snapshot size")
        write_new(root, "snapshot.json", canonical(stage))
        os.fsync(private); os.fsync(root)
        return {"state": "snapshotted", "stage": stage}
    finally:
        os.close(private)


def verify_snapshot(request):
    expected = request["expected"]
    root = request["root"]
    if expected["version"] != 2 or expected["root"] != root or expected["workspace"] != request["workspace"] or expected["binding"] != signed_binding(request) or expected["ownerDigest"] != digest(canonical(request["owner"])):
        raise ValueError("native stage binding")
    if len(canonical(expected)) > MAX_INDEX or len(expected["tracked"]) > MAX_FILES:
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
        if read(root_fd, "snapshot.json", MAX_INDEX)[0] != canonical(expected): raise ValueError("snapshot changed")
        if read(private, "config", 4096)[0] != FIXED_CONFIG or read(root_fd, "original-index", MAX_INDEX)[1]["sha256"] != expected["indexSignature"]["sha256"]:
            raise ValueError("private source changed")
    finally:
        os.close(private); os.close(root_fd)
    return expected


def verify_stage(request):
    expected = verify_snapshot(request)
    root = request["root"]
    accepted = request["accepted"]
    if not OID.fullmatch(accepted): raise ValueError("accepted SHA")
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




def transaction_paths(expected, owner):
    nonce = digest(canonical(owner))[:32]
    prefix = expected["headRef"].rsplit("/", 1)[0] + "/.adam-signed-" + nonce
    return nonce, prefix + ".before", prefix + ".after"




def current_fingerprint(workspace, metadata, expected, before, after, committed=False):
    normalize = expected["referenceSignature"] if committed else None
    return source_fingerprint(workspace, metadata, expected["tracked"], expected["headRef"], (before, after), normalize)


def verify_ref(metadata, reference, accepted):
    data, info = read(metadata, reference, 4096)
    if data != (accepted + "\n").encode():
        raise ValueError("ref target")
    return info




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
    root = os.open(request["root"], os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if inspect(root, "apply.jsonl") is not None: raise ValueError("import already started; reconcile original operation")
    finally: os.close(root)
    nonce, before, after = transaction_paths(expected, request["owner"])
    # A positive refusal is emitted only by this exact helper before its first source write.
    try:
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source path changed")
        source_structure(metadata)
    except Exception:
        return {"state": "refused_before_write"}
    if source_fingerprint(workspace, metadata, expected["tracked"], expected["headRef"]) != expected["fingerprint"] or inspect(metadata, before) is not None or inspect(metadata, after) is not None:
        return {"state": "refused_before_write"}
    plan = object_plan(request["root"], expected, request["accepted"])
    preflight_objects(metadata, plan, nonce)
    if source_chain(request, workspace, metadata) != expected["sourceChain"]: return {"state": "refused_before_write"}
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
        if source_chain(request, workspace, metadata) != expected["sourceChain"] or current_fingerprint(workspace, metadata, expected, before, after, True) != expected["fingerprint"]:
            raise ValueError("post-apply source changed")
        journal.append({"record": "committed"})
        cleanup_ref_files(metadata, expected, before, after, request["accepted"])
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source changed during finalization")
        return {"state": "committed", "sha": request["accepted"]}
    finally:
        journal.close()


def repair(request, workspace, metadata):
    expected = verify_stage(request)
    if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("unknown source identity")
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
        if source_chain(request, workspace, metadata) != expected["sourceChain"] or current_fingerprint(workspace, metadata, expected, before, after, True) != expected["fingerprint"]:
            raise ValueError("changed committed source")
        cleanup_ref_files(metadata, expected, before, after, request["accepted"])
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source changed during repair")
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
        if source_chain(request, workspace, metadata) != expected["sourceChain"] or current_fingerprint(workspace, metadata, expected, before, after) != expected["fingerprint"]:
            raise ValueError("changed repaired source")
        if not rolled_back:
            journal.append({"record": "rolledBack"})
        cleanup_ref_files(metadata, expected, before, after, request["accepted"], after_intent and after_signature is None)
        if source_chain(request, workspace, metadata) != expected["sourceChain"]: raise ValueError("source changed during repair")
        return {"state": "repaired"}
    finally:
        journal.close()



def main():
    request = json.loads(sys.stdin.buffer.read(MAX_WAL + 1))
    if len(canonical(request)) > MAX_WAL: raise ValueError("request bound")
    root_path = request["root"]
    workspace_path = request["workspace"]
    if not isinstance(request["owner"], dict) or len(canonical(request["owner"])) > 16384 or not root_path.startswith("/") or not workspace_path.startswith("/") or os.path.commonpath((os.path.realpath(root_path), os.path.realpath(workspace_path))) == os.path.realpath(workspace_path):
        raise ValueError("scope")
    if request["action"] == "check":
        sys.stdout.write(json.dumps(signed_dispatch(request, "check")))
        return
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
    source_fds = []
    try:
        if request["action"] == "publish":
            verify_snapshot(request)
            sys.stdout.write(json.dumps(signed_dispatch(request, "publish")))
            return
        try: source_fds, workspace_fd, metadata_fd = open_source(request)
        except Exception:
            if request["action"] != "apply" or inspect(root_fd, "apply.jsonl") is not None: raise
            verify_stage(request)
            sys.stdout.write(json.dumps({"state": "refused_before_write"}))
            return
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
        for fd in reversed(source_fds): os.close(fd)
        os.close(lock); os.close(root_fd)

if __name__ == "__main__":
    try: main()
    except Exception:
        sys.stderr.write("Private signed Git transaction could not be verified.\n")
        raise SystemExit(71)
