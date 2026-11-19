"""Offline signed source-selection, exact dispatch and ref-WAL controls."""
import tempfile
import shutil
import unittest


class SignedPrivateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = os.path.realpath(self.temp.name)
        self.anchor = self.base + "/workspace"
        self.source = self.anchor + "/repos/selected"
        self.root = self.base + "/private"
        self.control = self.base + "/control"
        os.makedirs(self.source); os.mkdir(self.root); os.mkdir(self.control)
        self.env = {"PATH":"/usr/bin:/bin", "HOME":self.base, "GIT_CONFIG_NOSYSTEM":"1", "GIT_CONFIG_GLOBAL":"/dev/null"}
        self.seed("init", "-q", "-b", "main")
        with open(self.source + "/README", "w") as out: out.write("base\n")
        self.seed("add", "README")
        self.seed("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "base")
        self.old = self.seed("rev-parse", "HEAD")
        with open(self.source + "/README", "w") as out: out.write("approved staged bytes\n")
        self.seed("add", "README")
        tree = self.seed("write-tree")
        self.accepted = self.seed("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit-tree", tree, "-p", self.old, "-m", "Approved fixture")
        shutil.copytree(self.source, self.anchor + "/repos/sibling")
        with open(self.anchor + "/root-sentinel", "w") as out: out.write("root unchanged")
        owner = {"parentScope":"native-parent", "session":"native-session", "tool":"gh", "call":"signed-call", "nonce":"native-nonce"}
        self.request = {"root":self.root, "workspace":self.anchor, "sourceRelative":"repos/selected", "branch":"main", "owner":owner,
            "signedInput":{"repository":"acme/widgets", "branch":"main", "base":None, "headline":"Approved fixture", "body":None},
            "control":self.control, "dispatch":self.control + "/signed-dispatch/" + "/".join(owner[key].encode().hex() for key in ("session","tool","call"))}
        self.fds, self.workspace, self.metadata = open_source(self.request)
        self.root_fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)

    def tearDown(self):
        for fd in reversed(self.fds): os.close(fd)
        os.close(self.root_fd)
        self.temp.cleanup()

    def seed(self, *args):
        return subprocess.check_output(["/usr/bin/git", *args], cwd=self.source, env=self.env, stderr=subprocess.DEVNULL).decode().strip()

    def prepare(self):
        self.request["expected"] = snapshot(self.request, self.root_fd, self.workspace, self.metadata)["stage"]
        self.request["accepted"] = self.accepted
        private = directory(self.root_fd, "metadata")
        try: write_new(private, "FETCH_HEAD", (self.accepted + "\n").encode())
        finally: os.close(private)

    def test_nested_signed_apply_changes_only_selected_ref_and_keeps_private_cwd(self):
        self.seed("config", "remote.origin.url", "https://github.com/foreign/forbidden.git")
        anchor = os.open(self.anchor, os.O_RDONLY | os.O_DIRECTORY)
        try:
            before = {key:value for key,value in scan(anchor,content=True).items() if not key.startswith("repos/selected/")}
            index = read(self.metadata,"index",MAX_INDEX)[0]
            files = read(self.workspace,"README",4096)[0]
            self.prepare()
            stage = self.request["expected"]
            self.assertEqual(stage["binding"]["sourceRelative"], "repos/selected")
            self.assertEqual(stage["binding"]["repository"], "acme/widgets")
            self.assertEqual(stage["worktree"], self.root + "/worktree")
            self.assertEqual(signed_dispatch(self.request,"publish")["state"],"requested")
            self.assertEqual(apply(self.request,self.workspace,self.metadata)["state"],"committed")
            self.assertEqual(read(self.metadata,"refs/heads/main",4096)[0],(self.accepted+"\n").encode())
            self.assertEqual(read(self.metadata,"HEAD",4096)[0],b"ref: refs/heads/main\n")
            self.assertEqual(read(self.metadata,"index",MAX_INDEX)[0],index)
            self.assertEqual(read(self.workspace,"README",4096)[0],files)
            self.assertEqual({key:value for key,value in scan(anchor,content=True).items() if not key.startswith("repos/selected/")}, before)
            self.assertEqual(repair(self.request,self.workspace,self.metadata)["state"],"repaired")
            with self.assertRaises(ValueError): signed_dispatch(self.request,"publish")
        finally: os.close(anchor)

    def test_signed_dispatch_rejects_retarget_input_chain_legacy_and_repeat(self):
        self.prepare()
        chain = self.request["expected"]["sourceChain"]
        for field,value in [("sourceRelative","repos/sibling"),("workspace",self.anchor+"-other"),("branch","other")]:
            with self.subTest(field=field), self.assertRaises(ValueError): signed_dispatch(dict(self.request,**{field:value}),"bind",chain)
        for field,value in [("repository","foreign/repo"),("headline","Changed approved message")]:
            changed=dict(self.request); changed["signedInput"]=dict(changed["signedInput"],**{field:value})
            with self.subTest(field=field), self.assertRaises(ValueError): signed_dispatch(changed,"publish")
        with self.assertRaises(ValueError): signed_dispatch(self.request,"bind",chain[:-1])
        leaf=os.open(self.request["dispatch"],os.O_RDONLY|os.O_DIRECTORY)
        try:
            self.assertIsNone(inspect(leaf,"publication-requested"))
            os.unlink("binding.json",dir_fd=leaf)
            with self.assertRaises(ValueError): signed_dispatch(self.request,"check")
            with self.assertRaises(ValueError): signed_dispatch(self.request,"bind",chain)
        finally: os.close(leaf)

    def test_signed_replaced_ancestor_or_git_refuses_before_wal(self):
        self.prepare()
        for target in [self.anchor,self.anchor+"/repos",self.source,self.source+"/.git"]:
            with self.subTest(target=target):
                saved=target+"-original";os.rename(target,saved);shutil.copytree(saved,target)
                fds,w,m=open_source(self.request)
                try:
                    before=scan(w,content=True)
                    self.assertEqual(apply(self.request,w,m)["state"],"refused_before_write")
                    self.assertEqual(scan(w,content=True),before)
                    self.assertIsNone(inspect(self.root_fd,"apply.jsonl"))
                    with self.assertRaises(ValueError): repair(self.request,w,m)
                finally:
                    for fd in reversed(fds):os.close(fd)
                    shutil.rmtree(target);os.rename(saved,target)
        os.rename(self.anchor+"/repos",self.anchor+"/old-repos");os.mkdir(self.anchor+"/repos")
        os.rename(self.anchor+"/old-repos/selected",self.source)
        self.assertEqual(apply(self.request,self.workspace,self.metadata)["state"],"refused_before_write")

    def test_signed_partial_ref_repair_is_exact_and_replacement_remains_unknown(self):
        self.prepare()
        original=globals()["rename"]
        def lost(metadata,source,destination):
            original(metadata,source,destination)
            if destination.endswith(".before"):raise RuntimeError("lost rename acknowledgement")
        globals()["rename"]=lost
        try:
            with self.assertRaises(RuntimeError):apply(self.request,self.workspace,self.metadata)
        finally:globals()["rename"]=original
        with self.assertRaises(ValueError):apply(self.request,self.workspace,self.metadata)
        os.rename(self.anchor+"/repos",self.anchor+"/original-repos");shutil.copytree(self.anchor+"/original-repos",self.anchor+"/repos")
        fds,w,m=open_source(self.request)
        try:
            before=scan(w,content=True)
            with self.assertRaises(ValueError):repair(self.request,w,m)
            self.assertEqual(scan(w,content=True),before)
            with self.assertRaises(ValueError):repair(self.request,self.workspace,self.metadata)
        finally:
            for fd in reversed(fds):os.close(fd)
        shutil.rmtree(self.anchor+"/repos");os.rename(self.anchor+"/original-repos",self.anchor+"/repos")
        self.assertEqual(repair(self.request,self.workspace,self.metadata)["state"],"repaired")
        self.assertEqual(repair(self.request,self.workspace,self.metadata)["state"],"repaired")
        self.assertEqual(read(self.metadata,"refs/heads/main",4096)[0],(self.old+"\n").encode())

    def test_signed_unsupported_source_and_old_stage_fail_closed(self):
        os.symlink(self.anchor+"/repos",self.anchor+"/linked")
        os.mkdir(self.anchor+"/empty")
        os.mkdir(self.anchor+"/git-file")
        with open(self.anchor+"/git-file/.git","w") as out:out.write("gitdir: "+self.source+"/.git")
        for relative in ["linked/selected","empty","git-file","repos/selected/subdir","../outside"]:
            with self.subTest(relative=relative),self.assertRaises((ValueError,OSError)):open_source(dict(self.request,sourceRelative=relative))
        self.prepare()
        legacy=dict(self.request,expected=dict(self.request["expected"],version=1))
        with self.assertRaises(ValueError):verify_snapshot(legacy)
