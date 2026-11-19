"""Host-local graph/WAL controls. Production fixed-host transport is exercised separately."""
import tempfile
import unittest


class FetchPrivateTests(unittest.TestCase):
    def setUp(self):
        # macOS cannot install RLIMIT_AS. These small offline graph/WAL fixtures
        # retain file/descriptor caps; unchanged full limits are qualified in Linux Docker.
        if sys.platform == "darwin":
            original_limits = globals()["fetch_limits"]
            def host_query_limits():
                resource.setrlimit(resource.RLIMIT_FSIZE, (FETCH_MAX_PACK, FETCH_MAX_PACK))
                resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
            globals()["fetch_limits"] = host_query_limits
            self.addCleanup(lambda: globals().__setitem__("fetch_limits", original_limits))
        self.temporary = tempfile.TemporaryDirectory()
        self.base = self.temporary.name
        self.workspace = self.base + "/workspace"
        self.root = self.base + "/private"
        self.control = self.base + "/control"
        for path in (self.workspace, self.root, self.control): os.mkdir(path)
        def seed(*args):
            return subprocess.check_output(["/usr/bin/git", *args], cwd=self.workspace,
                env={"PATH":"/usr/bin:/bin", "HOME":self.base, "GIT_CONFIG_NOSYSTEM":"1", "GIT_CONFIG_GLOBAL":"/dev/null"}, stderr=subprocess.DEVNULL).decode().strip()
        self.seed = seed
        seed("init", "-q", "-b", "main")
        with open(self.workspace + "/README", "w") as out: out.write("original\n")
        seed("add", "README")
        seed("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "base")
        self.old = seed("rev-parse", "HEAD")
        os.mkdir(self.workspace + "/nested")
        with open(self.workspace + "/nested/new", "w") as out: out.write("new graph\n")
        seed("add", "nested/new")
        seed("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "accepted")
        self.accepted = seed("rev-parse", "HEAD")
        seed("bundle", "create", self.base + "/remote.bundle", "main")
        seed("reset", "--hard", self.old)
        # Remove the accepted loose objects from source; import must genuinely install them.
        keep = set(seed("rev-list", "--objects", self.old).splitlines())
        keep = {line.split(" ", 1)[0] for line in keep}
        for prefix in os.listdir(self.workspace + "/.git/objects"):
            if len(prefix) != 2: continue
            directory_path = self.workspace + "/.git/objects/" + prefix
            for name in os.listdir(directory_path):
                if prefix + name not in keep: os.unlink(directory_path + "/" + name)
            if not os.listdir(directory_path): os.rmdir(directory_path)
        with open(self.workspace + "/README", "w") as out: out.write("unstaged retained bytes\n")
        with open(self.workspace + "/untracked", "w") as out: out.write("untracked retained bytes\n")
        self.request = {"action":"snapshot", "root":self.root, "workspace":self.workspace,
            "session":"session", "tool":"gh", "call":"call", "parentScope":"parent",
            "owner":{"session":"session","tool":"gh","call":"call","parentScope":"parent","nonce":"nonce"},
            "control":self.control,"dispatch":self.control+"/fetch-dispatch/session/tool/call",
            "url":"https://github.com/acme/widgets.git","reference":"refs/heads/main"}
        self.root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        self.workspace_fd = os.open(self.workspace, os.O_RDONLY | os.O_DIRECTORY)
        self.metadata_fd = directory(self.workspace_fd, ".git")

    def tearDown(self):
        for fd in (self.metadata_fd, self.workspace_fd, self.root_fd): os.close(fd)
        self.temporary.cleanup()

    def prepare(self, original_fetch_head=False):
        if original_fetch_head: write_new(self.metadata_fd, "FETCH_HEAD", b"original FETCH_HEAD\n")
        self.request["expected"] = snapshot_fetch(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        subprocess.run(["/usr/bin/git", "--git-dir="+self.root+"/metadata", "-c", "protocol.file.allow=always", "fetch", "--no-tags", self.base+"/remote.bundle", "refs/heads/main"],
            cwd=self.root, env=environment(self.root, False), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)
        graph = validate_graph(self.root, self.accepted)
        graph.update({"ownerDigest":self.request["expected"]["ownerDigest"], "binding":binding(self.request)})
        encoded = canonical(graph); write_new(self.root_fd, "graph.json", encoded)
        self.request.update({"accepted":self.accepted,"graphDigest":digest(encoded)})
        return graph

    def test_complete_graph_import_preserves_source_and_updates_only_fetch_head(self):
        graph = self.prepare(True)
        self.assertGreater(len(graph["objects"]), 3)
        self.assertEqual(apply_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)["state"], "committed")
        self.assertEqual(read(self.metadata_fd,"FETCH_HEAD",4096)[0],fetch_head(self.request))
        self.assertEqual(self.seed("rev-parse","HEAD"),self.old)
        self.assertEqual(self.seed("cat-file","-t",self.accepted),"commit")
        self.assertEqual(self.seed("show",self.accepted+":nested/new"),"new graph")
        self.assertEqual(repair_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)["state"],"repaired")
        nonce,before,after=transaction_names(self.request)
        new=[oid for oid in graph["objects"] if "objects/"+oid[:2]+"/"+oid[2:] not in self.request["expected"]["state"]["git"]]
        self.assertEqual(normalized_state(self.workspace_fd,self.metadata_fd,self.request["expected"],new,nonce,before,after),self.request["expected"]["state"])

    def test_each_uncertain_rename_repairs_original_exact_bytes_and_never_refetches(self):
        self.prepare(True)
        original_rename = globals()["rename"]
        calls = []
        def interrupted(metadata, source, destination):
            original_rename(metadata,source,destination)
            calls.append(destination)
            if destination.endswith(".before"): raise RuntimeError("lost rename acknowledgement")
        globals()["rename"] = interrupted
        try:
            with self.assertRaises(RuntimeError): apply_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)
        finally: globals()["rename"] = original_rename
        self.assertTrue(calls)
        self.assertEqual(repair_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)["state"],"repaired")
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request["expected"]["state"])
        self.assertEqual(repair_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)["state"],"repaired")

    def test_absent_fetch_head_and_partial_owned_object_writes_repair(self):
        self.prepare()
        original_write = globals()["write_new"]
        def interrupted(root,path,data,mode=0o600):
            if path.startswith("objects/") and "/.adam-fetch-" in path:
                original_write(root,path,data[:max(1,len(data)//2)],mode)
                raise RuntimeError("interrupted object write")
            original_write(root,path,data,mode)
        globals()["write_new"] = interrupted
        try:
            with self.assertRaises(RuntimeError): apply_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)
        finally: globals()["write_new"] = original_write
        repair_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request["expected"]["state"])

    def test_drift_refuses_before_wal_or_source_write(self):
        self.prepare()
        with open(self.workspace+"/README","a") as out: out.write("concurrent edit")
        current=source_state(self.workspace_fd,self.metadata_fd)
        self.assertEqual(apply_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)["state"],"refused_before_write")
        self.assertIsNone(inspect(self.root_fd,"apply.jsonl"))
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),current)

    def test_unknown_repair_preserves_pause_required_state_and_foreign_bytes(self):
        self.prepare(True)
        original_rename=globals()["rename"]
        def interrupted(metadata,source,destination):
            original_rename(metadata,source,destination)
            if destination.endswith(".before"): raise RuntimeError("unknown")
        globals()["rename"]=interrupted
        try:
            with self.assertRaises(RuntimeError): apply_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)
        finally: globals()["rename"]=original_rename
        write_new(self.metadata_fd,"FETCH_HEAD",b"foreign value\n")
        with self.assertRaises(ValueError): repair_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)
        self.assertEqual(read(self.metadata_fd,"FETCH_HEAD",4096)[0],b"foreign value\n")

    def test_object_and_traversal_limits_fail_before_source_mutation(self):
        self.prepare()
        for key,limit in [("FETCH_MAX_OBJECT",1),("FETCH_MAX_OBJECTS",1),("FETCH_MAX_DECODED",1),("FETCH_MAX_DEPTH",0)]:
            old=globals()[key]; globals()[key]=limit
            # Start a clean verified namespace for each independent validation refusal.
            subprocess.run(["/bin/rm","-rf",self.root+"/verified"],check=True)
            os.mkdir(self.root+"/verified")
            try:
                with self.assertRaises(ValueError): validate_graph(self.root,self.accepted)
            finally: globals()[key]=old
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request["expected"]["state"])
        self.assertIsNone(inspect(self.root_fd,"apply.jsonl"))

    def test_private_size_and_compressed_corruption_are_refused(self):
        graph=self.prepare()
        bound=globals()["FETCH_MAX_PRIVATE"];globals()["FETCH_MAX_PRIVATE"]=1
        try:
            with self.assertRaises(ValueError):private_size(self.root)
        finally:globals()["FETCH_MAX_PRIVATE"]=bound
        oid=next(iter(graph["objects"]))
        path=self.root+"/verified/"+oid[:2]+"/"+oid[2:]
        with open(path,"wb") as out:out.write(b"corrupt")
        self.assertEqual(apply_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)["state"],"refused_before_write")
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request["expected"]["state"])

    def test_same_call_requested_fence_survives_a_new_private_root_and_changed_target(self):
        self.prepare()
        dispatch(self.request,True)
        with self.assertRaises(ValueError):dispatch(self.request)
        request=dict(self.request);request["url"]="https://github.com/acme/other.git"
        with self.assertRaises(ValueError):dispatch(request)
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request["expected"]["state"])

    def test_torn_wal_never_assumes_no_effect(self):
        self.prepare()
        write_new(self.root_fd,"apply.jsonl",b'{"record":"header"')
        with self.assertRaises(ValueError):repair_fetch(self.request,self.root_fd,self.workspace_fd,self.metadata_fd)
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request["expected"]["state"])

    def test_missing_parent_and_unsafe_tree_are_rejected_before_import(self):
        self.prepare()
        # Write test objects directly into the isolated private store, never the source.
        def object_id(kind, body):
            raw=kind.encode()+b' '+str(len(body)).encode()+b'\0'+body
            oid=hashlib.sha1(raw).hexdigest()
            ensure(self.root_fd,'metadata/objects/'+oid[:2])
            path='metadata/objects/'+oid[:2]+'/'+oid[2:]
            if inspect(self.root_fd,path) is None:write_new(self.root_fd,path,zlib.compress(raw))
            return oid
        blob=object_id('blob',b'data')
        unsafe=object_id('tree',b'100644 .git\0'+bytes.fromhex(blob))
        good=object_id('tree',b'100644 good\0'+bytes.fromhex(blob))
        for tree,parents in [(unsafe,b''),(good,b'parent '+b'0'*40+b'\n')]:
            commit=object_id('commit',b'tree '+tree.encode()+b'\n'+parents+b'author Fixture <fixture@example.invalid> 1 +0000\ncommitter Fixture <fixture@example.invalid> 1 +0000\n\nmessage\n')
            subprocess.run(['/bin/rm','-rf',self.root+'/verified'],check=True);os.mkdir(self.root+'/verified')
            with self.assertRaises(ValueError):validate_graph(self.root,commit)
        self.assertIsNone(inspect(self.root_fd,'apply.jsonl'))
        self.assertEqual(source_state(self.workspace_fd,self.metadata_fd),self.request['expected']['state'])
