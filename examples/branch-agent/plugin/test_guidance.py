import hashlib
import json
from pathlib import Path
import subprocess
import shutil
from unittest.mock import patch
import tempfile
import unittest

from package import package


class GuidanceFixture(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / 'system-source'
        self.source.mkdir()
        self.git('init', '-q')
        self.git('remote', 'add', 'origin', 'https://github.com/gethamster/system.git')
        self.agent = self.source / 'apps/agent/agent'
        self.baseline = b'# Build useful software\n\nFinish the authorized outcome.\n'
        self.write('operating-principles.md', self.baseline)
        self.skill = b'---\nname: fixture\ndescription: Exercise exact shared guidance.\n---\n\nRead [details](references/details.md).\n'
        self.write('skills/fixture/SKILL.md', self.skill)
        self.write('skills/fixture/references/details.md', b'Use the existing owner.\n')
        self.write('skills/upstream-maintenance/SKILL.md', b'private project routine\n')
        self.write('skills/organization.rs', b'private dynamic resolver\n')
        self.write('native-workflow.md', b'system_work_inspect native-only tool\n')
        self.revision = self.commit()

    def git(self, *args):
        return subprocess.check_output(['git', '-C', str(self.source), *args], text=True).strip()

    def write(self, name, content):
        destination = self.agent / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(content)

    def commit(self):
        self.git('add', '.')
        self.git('-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'fixture')
        return self.git('rev-parse', 'HEAD')

    def build(self, output, **kwargs):
        return package(None, output, 'claude-code', system_source=self.source,
                       system_revision=self.revision, **kwargs)



class GuidanceTest(GuidanceFixture):
    def test_both_formats_preserve_exact_committed_guidance_and_provenance(self):
        self.write('operating-principles.md', b'uncommitted replacement\n')
        self.write('skills/fixture/references/details.md', b'dirty reference\n')
        for format_name in ('portable', 'claude-code'):
            with self.subTest(format=format_name):
                target = self.root / format_name
                package('https://system.example' if format_name == 'portable' else None,
                        target, format_name, system_source=self.source, system_revision=self.revision)
                self.assertEqual((target / 'skills/fixture/SKILL.md').read_bytes(), self.skill)
                self.assertEqual((target / 'skills/fixture/references/details.md').read_bytes(), b'Use the existing owner.\n')
                entry = (target / 'skills/system-delivery/SKILL.md').read_bytes()
                self.assertEqual(entry.count(self.baseline), 1)
                self.assertNotIn(b'uncommitted replacement', entry)
                self.assertFalse((target / 'skills/upstream-maintenance').exists())
                self.assertFalse((target / 'skills/organization.rs').exists())
                self.assertNotIn('system_work_inspect', '\n'.join(p.read_text() for p in target.rglob('*.md')))
                receipt = json.loads((target / 'system-guidance.json').read_text())
                self.assertEqual(receipt['revision'], self.revision)
                self.assertEqual(receipt['files']['operating-principles.md'], hashlib.sha256(self.baseline).hexdigest())

    def test_default_revision_comes_from_the_plugin_pin(self):
        plugin = self.root / 'plugin-source'
        shutil.copytree(Path(__file__).parent, plugin)
        (plugin / 'system-guidance.json').write_text(json.dumps({
            'repository': 'https://github.com/gethamster/system.git', 'revision': self.revision}))
        target = self.root / 'pinned'
        with patch('package.__file__', str(plugin / 'package.py')):
            package(None, target, 'claude-code', system_source=self.source)
        self.assertEqual(json.loads((target / 'system-guidance.json').read_text())['revision'], self.revision)
        (plugin / 'system-guidance.json').write_text(json.dumps({
            'repository': 'https://example.invalid/other', 'revision': self.revision}))
        with patch('package.__file__', str(plugin / 'package.py')):
            with self.assertRaises(ValueError):
                package(None, self.root / 'wrong-pin', 'claude-code', system_source=self.source)
        self.assertFalse((self.root / 'wrong-pin').exists())

    def test_branch_names_missing_commits_and_missing_baselines_fail_before_output(self):
        for revision in ('main', 'HEAD', 'a' * 40):
            with self.subTest(revision=revision):
                target = self.root / ('rejected-' + revision)
                with self.assertRaises(ValueError):
                    package(None, target, 'claude-code', system_source=self.source, system_revision=revision)
                self.assertFalse(target.exists())
        (self.agent / 'operating-principles.md').unlink()
        self.revision = self.commit()
        with self.assertRaises(ValueError):
            self.build(self.root / 'no-baseline')
        self.assertFalse((self.root / 'no-baseline').exists())

    def test_source_requires_expected_repository(self):
        self.git('remote', 'set-url', 'origin', 'https://example.invalid/other.git')
        with self.assertRaises(ValueError):
            self.build(self.root / 'other-repo')
        self.assertFalse((self.root / 'other-repo').exists())

    def test_symlinks_invalid_utf8_frontmatter_and_missing_references_fail_before_output(self):
        changes = (
            ('skills/fixture/references/details.md', b'\xff'),
            ('skills/fixture/SKILL.md', b'---\nname: different\ndescription: bad\n---\n'),
            ('skills/fixture/SKILL.md', b'---\nname: fixture\ndescription: bad\n---\n[missing](references/no.md)\n'),
        )
        for index, (name, content) in enumerate(changes):
            self.git('reset', '--hard', '-q', self.revision)
            self.write(name, content)
            bad_revision = self.commit()
            target = self.root / f'bad-{index}'
            with self.assertRaises(ValueError):
                package(None, target, 'claude-code', system_source=self.source, system_revision=bad_revision)
            self.assertFalse(target.exists())
        self.git('reset', '--hard', '-q', self.revision)
        destination = self.agent / 'skills/fixture/references/details.md'
        destination.unlink()
        destination.symlink_to('/etc/passwd')
        self.revision = self.commit()
        with self.assertRaises(ValueError):
            self.build(self.root / 'symlink')
        self.assertFalse((self.root / 'symlink').exists())


if __name__ == '__main__':
    unittest.main()
