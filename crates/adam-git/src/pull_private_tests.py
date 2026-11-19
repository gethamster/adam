"""Offline pull controls sharing the existing bounded graph fixture; native ownership is separate."""


class PullPrivateTests(FetchPrivateTests):
    def setUp(self):
        super().setUp()
        with open(self.workspace + "/README", "w") as out: out.write("original\n")

    def prepare_pull(self, nested=False):
        if nested: self.select_nested()
        self.request["expected"] = pull_snapshot(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        subprocess.run(["/usr/bin/git", "--git-dir=" + self.root + "/metadata", "-c", "protocol.file.allow=always", "fetch", "--no-tags", self.base + "/remote.bundle", "refs/heads/main"],
                       cwd=self.root, env=environment(self.root, False), check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        graph = validate_graph(self.root, self.accepted)
        graph.update({"ownerDigest": self.request["expected"]["ownerDigest"], "binding": binding(self.request)})
        encoded = canonical(graph); write_new(self.root_fd, "graph.json", encoded)
        self.request.update({"accepted": self.accepted, "graphDigest": digest(encoded)})
        return pull_plan(self.request, self.root_fd)

    def assert_completed(self):
        self.assertEqual(self.seed("rev-parse", "HEAD"), self.accepted)
        self.assertEqual(self.seed("--no-optional-locks", "status", "--porcelain", "--untracked-files=no"), "")
        self.assertEqual(read(self.workspace_fd, "README", 4096)[0], b"original\n")
        self.assertEqual(read(self.workspace_fd, "nested/new", 4096)[0], b"new graph\n")
        self.assertEqual(read(self.workspace_fd, "untracked", 4096)[0], b"untracked retained bytes\n")
        self.assertEqual(read(self.metadata_fd, "FETCH_HEAD", 4096)[0], fetch_head(self.request))
        self.assertFalse(any(".adam-pull-" in path for path in scan(self.workspace_fd)))

    def test_clean_fast_forward_changes_tree_index_ref_and_preserves_untracked(self):
        self.prepare_pull()
        self.assertEqual(apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)["state"], "committed")
        self.assert_completed()
        # A second apply never repeats a transaction; exact repair recognizes its commit.
        with self.assertRaises(ValueError): apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        repair_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)

    def test_nested_success_preserves_root_and_sibling_identities(self):
        self.select_nested()
        anchor = os.open(self.request["workspace"], os.O_RDONLY | os.O_DIRECTORY)
        def unselected(): return {p: v for p, v in scan(anchor, content=True).items() if not p.startswith("repos/selected/")}
        try:
            before = unselected(); self.prepare_pull()
            apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
            self.assert_completed(); self.assertEqual(unselected(), before)
        finally: os.close(anchor)

    def test_dirty_snapshot_refuses_without_source_effects(self):
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        with open(self.workspace + "/README", "a") as out: out.write("dirty")
        changed = pull_inventory(self.workspace_fd, self.metadata_fd)
        with self.assertRaises(ValueError): pull_snapshot(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), changed)
        self.assertNotEqual(changed, before)
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))

    def test_staged_and_hidden_index_state_refuse_without_source_writes(self):
        for mode in ("staged", "assume-unchanged", "skip-worktree"):
            with self.subTest(mode=mode):
                case = PullPrivateTests("runTest"); case.setUp()
                try:
                    if mode == "staged":
                        with open(case.workspace + "/README", "w") as out: out.write("staged\n")
                        case.seed("add", "README")
                    else: case.seed("update-index", "--" + mode, "README")
                    before = pull_inventory(case.workspace_fd, case.metadata_fd)
                    with case.assertRaises(ValueError): pull_snapshot(case.request, case.root_fd, case.workspace_fd, case.metadata_fd)
                    case.assertEqual(pull_inventory(case.workspace_fd, case.metadata_fd), before)
                    case.assertIsNone(inspect(case.root_fd, "apply.jsonl"))
                finally: case.tearDown()

    def test_divergence_refuses_before_wal(self):
        self.prepare_pull()
        plan, graph = pull_load_plan(self.request, self.root_fd)
        # A different local commit cannot be treated as an ancestor merely because it is known.
        changed = copy.deepcopy(self.request)
        changed["expected"]["headOid"] = "f" * 40
        encoded = canonical(changed["expected"])
        fd = os.open("snapshot.json", os.O_WRONLY | os.O_TRUNC, dir_fd=self.root_fd)
        with os.fdopen(fd, "wb") as out: out.write(encoded)
        with self.assertRaises(ValueError): pull_plan(changed, self.root_fd)
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))
        self.assertEqual(self.seed("rev-parse", "HEAD"), self.old)

    def change_remote(self, change):
        self.seed("-c", "protocol.file.allow=always", "fetch", self.base + "/remote.bundle", "refs/heads/main")
        self.seed("reset", "--hard", self.accepted)
        change()
        self.seed("add", "-u")
        if os.path.exists(self.workspace + "/.gitattributes"): self.seed("add", ".gitattributes")
        self.seed("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "remote change")
        self.accepted = self.seed("rev-parse", "HEAD")
        os.unlink(self.base + "/remote.bundle")
        self.seed("bundle", "create", self.base + "/remote.bundle", "main")
        self.seed("reset", "--hard", self.old)

    def test_untracked_collision_refuses_without_source_writes(self):
        os.mkdir(self.workspace + "/nested")
        with open(self.workspace + "/nested/new", "w") as out: out.write("untracked ownership")
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        with self.assertRaises(ValueError): self.prepare_pull()
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)

    def test_incoming_attributes_refuse_without_source_writes(self):
        def change():
            with open(self.workspace + "/.gitattributes", "w") as out: out.write("* filter=external\n")
        self.change_remote(change)
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        with self.assertRaises(ValueError): self.prepare_pull()
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)

    def test_incoming_executable_refuses_without_source_writes(self):
        self.change_remote(lambda: os.chmod(self.workspace + "/nested/new", 0o755))
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        with self.assertRaises(ValueError): self.prepare_pull()
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)

    def test_noop_preserves_index_and_ref_identity(self):
        os.unlink(self.base + "/remote.bundle")
        self.seed("bundle", "create", self.base + "/remote.bundle", "main")
        self.accepted = self.old
        before = source_state(self.workspace_fd, self.metadata_fd)
        self.prepare_pull(); apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        after = source_state(self.workspace_fd, self.metadata_fd)
        for name in ("HEAD", "index", "refs/heads/main"):
            self.assertEqual(before["git"][name], after["git"][name])
        self.assertEqual(before["files"], after["files"])

    def test_tracked_update_and_delete_keep_index_consistent(self):
        def change():
            with open(self.workspace + "/README", "w") as out: out.write("updated\n")
        self.change_remote(change)
        self.prepare_pull(); apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertEqual(read(self.workspace_fd, "README", 4096)[0], b"updated\n")
        self.assertEqual(self.seed("--no-optional-locks", "status", "--porcelain", "--untracked-files=no"), "")

    def test_tracked_delete_keeps_index_consistent(self):
        self.change_remote(lambda: os.unlink(self.workspace + "/README"))
        self.prepare_pull(); apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertIsNone(inspect(self.workspace_fd, "README"))
        self.assertEqual(self.seed("rev-parse", "HEAD"), self.accepted)
        self.assertEqual(self.seed("--no-optional-locks", "status", "--porcelain", "--untracked-files=no"), "")

    def test_source_drift_refuses_without_partial_import(self):
        self.prepare_pull()
        with open(self.workspace + "/untracked", "a") as out: out.write("foreign")
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        self.assertEqual(apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)["state"], "refused_before_write")
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))

    def test_lost_rename_ack_repairs_forward_without_fetch(self):
        self.prepare_pull()
        original = globals()["rename"]
        def lost(fd, source, destination):
            original(fd, source, destination)
            if destination == "index": raise RuntimeError("index rename committed, reply lost")
        globals()["rename"] = lost
        try:
            with self.assertRaises(RuntimeError): apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        finally: globals()["rename"] = original
        # Remove the remote fixture: repair has no authority or need to refetch it.
        os.unlink(self.base + "/remote.bundle")
        self.assertEqual(repair_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)["state"], "repaired")
        self.assert_completed()

    def test_commit_reply_loss_preserves_known_new_state(self):
        self.prepare_pull(); original = Journal.append
        def lost(journal, record):
            original(journal, record)
            if record == {"record": "committed"}: raise RuntimeError("commit reply lost")
        Journal.append = lost
        try:
            with self.assertRaises(RuntimeError): apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        finally: Journal.append = original
        self.assertEqual(self.seed("rev-parse", "HEAD"), self.accepted)
        repair_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assert_completed()

    def test_every_rename_reply_loss_reconciles_without_refetch(self):
        plan = self.prepare_pull()
        count = sum(int(action["before"] is not None) + int(action["directory"] or action["content"] is not None) for action in plan["actions"])
        for number in range(1, count + 1):
            with self.subTest(rename=number):
                case = PullPrivateTests("runTest"); case.setUp()
                original = globals()["rename"]; calls = [0]
                def lost(fd, source, destination):
                    original(fd, source, destination); calls[0] += 1
                    if calls[0] == number: raise RuntimeError("rename effect committed; reply lost")
                try:
                    case.prepare_pull(); globals()["rename"] = lost
                    with case.assertRaises(RuntimeError): apply_pull(case.request, case.root_fd, case.workspace_fd, case.metadata_fd)
                    globals()["rename"] = original
                    os.unlink(case.base + "/remote.bundle")
                    repair_pull(case.request, case.root_fd, case.workspace_fd, case.metadata_fd)
                    case.assert_completed()
                finally:
                    globals()["rename"] = original; case.tearDown()

    def test_foreign_replacement_and_torn_wal_never_repeat_source_writes(self):
        self.prepare_pull(); original = globals()["rename"]
        def lost(fd, source, destination):
            original(fd, source, destination)
            if destination == "index": raise RuntimeError("lost")
        globals()["rename"] = lost
        try:
            with self.assertRaises(RuntimeError): apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        finally: globals()["rename"] = original
        # Same bytes in a replacement inode are foreign, not proof of the prepared index.
        body = read(self.metadata_fd, "index", MAX_INDEX)[0]
        os.rename(self.workspace + "/.git/index", self.workspace + "/.git/foreign-backup")
        write_new(self.metadata_fd, "index", body)
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        with self.assertRaises(ValueError): repair_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)
        fd = os.open("apply.jsonl", os.O_WRONLY | os.O_APPEND, dir_fd=self.root_fd)
        os.write(fd, b'{"torn":'); os.close(fd)
        with self.assertRaises(ValueError): repair_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)

    def test_unconfirmed_preparation_is_unknown_not_adopted(self):
        plan = self.prepare_pull(); original = Journal.append
        def lost(journal, record):
            if record["record"] == "prepared": raise RuntimeError("no durable inode receipt")
            original(journal, record)
        Journal.append = lost
        try:
            with self.assertRaises(RuntimeError): apply_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        finally: Journal.append = original
        before = pull_inventory(self.workspace_fd, self.metadata_fd)
        with self.assertRaises(ValueError): repair_pull(self.request, self.root_fd, self.workspace_fd, self.metadata_fd)
        self.assertEqual(pull_inventory(self.workspace_fd, self.metadata_fd), before)
        self.assertEqual(self.seed("rev-parse", "HEAD"), self.old)

    def test_operation_binding_cannot_retarget_fetch_or_pull(self):
        self.prepare_pull(); dispatch(self.request, True)
        for changes in ({"reference": "refs/heads/other"}, {"sourceRelative": "elsewhere"}):
            with self.assertRaises((ValueError, KeyError)): dispatch(dict(self.request, **changes))
        with self.assertRaises(ValueError): dispatch(self.request, True)
        self.assertIsNone(inspect(self.root_fd, "apply.jsonl"))
