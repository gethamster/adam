#!/usr/bin/env python3
"""Create a credential-free, instance-specific portable plugin directory."""
import argparse
import json
from pathlib import Path
import shutil
from urllib.parse import urlsplit


def package(origin: str, output: Path) -> None:
    parsed = urlsplit(origin)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/") or any(c.isspace() for c in origin)):
        raise ValueError("instance must be an HTTPS origin without credentials, path, query, or fragment")
    # Validate malformed ports before writing any files.
    _ = parsed.port
    source = Path(__file__).resolve().parent
    target = output.resolve()
    if target == source or source in target.parents:
        raise ValueError("output must be outside the plugin source directory")
    if target.exists():
        raise ValueError("output already exists; choose a new directory")
    config = json.loads((source / "mcp.json").read_text())
    config["mcpServers"]["system"]["url"] = origin.rstrip("/") + "/eve/v1/mcp"
    target.mkdir(parents=True)
    shutil.copy2(source / "plugin.json", target / "plugin.json")
    shutil.copytree(source / "skills", target / "skills")
    (target / "mcp.json").write_text(json.dumps(config, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        package(args.instance, args.output)
    except ValueError as error:
        parser.error(str(error))
