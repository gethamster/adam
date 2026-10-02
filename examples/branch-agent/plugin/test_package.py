import json
from pathlib import Path
import tempfile
import unittest
from package import package


class PackageTest(unittest.TestCase):
    def test_package_contains_portable_manifest_and_instance_without_credentials(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "system"
            package("https://system.example/", target)
            config = json.loads((target / "mcp.json").read_text())
            self.assertEqual(config["mcpServers"]["system"], {
                "type": "streamable-http", "url": "https://system.example/eve/v1/mcp"})
            self.assertEqual(json.loads((target / "plugin.json").read_text())["name"], "system")
            self.assertTrue((target / "skills/system-delivery/SKILL.md").is_file())
            with self.assertRaises(ValueError):
                package("https://other.example", target)
            self.assertEqual(json.loads((target / "mcp.json").read_text()), config)

    def test_invalid_origins_never_create_output(self):
        for origin in ["http://example.com", "https://user:secret@example.com", "https://example.com/path",
                       "https://example.com?token=secret", "https://example.com#fragment", "https://example.com:bad",
                       "https://", "https://bad host"]:
            with self.subTest(origin=origin), tempfile.TemporaryDirectory() as directory:
                target = Path(directory) / "system"
                with self.assertRaises(ValueError):
                    package(origin, target)
                self.assertFalse(target.exists())

    def test_source_cannot_be_overwritten_or_nested(self):
        with self.assertRaises(ValueError):
            package("https://example.com", Path(__file__).parent / "nested")


if __name__ == "__main__":
    unittest.main()
