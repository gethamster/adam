import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from package import package
from test_guidance import GuidanceFixture


class PackageTest(GuidanceFixture):
    def package(self, origin, target, format="portable"):
        return package(origin, target, format, system_source=self.source, system_revision=self.revision)

    def test_package_contains_portable_manifest_and_instance_without_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "system"
            self.package("https://system.example/", target)
            config = json.loads((target / "mcp.json").read_text())
            self.assertEqual(config["mcpServers"]["system"], {
                "type": "streamable-http", "url": "https://system.example/eve/v1/mcp"})
            self.assertEqual(json.loads((target / "plugin.json").read_text())["name"], "system")
            self.assertTrue((target / "skills/system-delivery/SKILL.md").is_file())
            with self.assertRaises(ValueError):
                self.package("https://other.example", target)
            self.assertEqual(json.loads((target / "mcp.json").read_text()), config)

    def test_claude_adapter_retains_skills_without_connection_or_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "system"
            source_manifest = {"name": "system", "version": "0.1.0", "description": "test",
                               "mcpServers": {"private": {"url": "https://private.example",
                                                        "headers": {"Authorization": "Bearer secret-canary"}}}}
            with patch("package.json.loads", return_value=source_manifest):
                self.package("https://private.example", target, "claude-code")
            manifest = json.loads((target / ".claude-plugin/plugin.json").read_text())
            self.assertEqual(set(manifest), {"name", "version", "description"})
            self.assertEqual(manifest["name"], "system")
            self.assertTrue((target / "skills/system-delivery/SKILL.md").is_file())
            self.assertTrue((target / "skills/system-delivery/references/workflow-protocol.md").is_file())
            self.assertFalse((target / "mcp.json").exists())
            self.assertFalse((target / ".mcp.json").exists())
            emitted = "".join(p.read_text() for p in target.rglob("*") if p.is_file())
            self.assertNotIn("private.example", emitted)
            self.assertNotIn("Bearer secret-canary", emitted)

    def test_claude_adapter_needs_no_instance(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "system"
            self.package(None, target, "claude-code")
            self.assertTrue((target / ".claude-plugin/plugin.json").is_file())

    def test_invalid_manifest_is_rejected_before_output(self):
        for manifest in [{}, {"name": "system", "version": 12, "description": "test"}]:
            with self.subTest(manifest=manifest), tempfile.TemporaryDirectory() as directory:
                target = Path(directory) / "system"
                with patch("package.json.loads", return_value=manifest):
                    with self.assertRaises(ValueError):
                        self.package(None, target, "claude-code")
                self.assertFalse(target.exists())

    def test_missing_manifest_is_rejected_before_output(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "system"
            with patch("package.Path.read_text", side_effect=FileNotFoundError("plugin.json")):
                with self.assertRaises(FileNotFoundError):
                    self.package(None, target, "claude-code")
            self.assertFalse(target.exists())

    def test_invalid_origins_never_create_output(self):
        for origin in ["http://example.com", "https://user:secret@example.com", "https://example.com/path",
                       "https://example.com?token=secret", "https://example.com#fragment", "https://example.com:bad",
                       "https://", "https://bad host"]:
            with self.subTest(origin=origin), tempfile.TemporaryDirectory() as directory:
                target = Path(directory) / "system"
                with self.assertRaises(ValueError):
                    self.package(origin, target)
                self.assertFalse(target.exists())

    def test_source_cannot_be_overwritten_or_nested(self):
        with self.assertRaises(ValueError):
            self.package("https://example.com", Path(__file__).parent / "nested")


if __name__ == "__main__":
    unittest.main()
