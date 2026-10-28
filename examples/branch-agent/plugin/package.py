#!/usr/bin/env python3
"""Create a credential-free, instance-specific portable plugin directory."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
from urllib.parse import urlsplit

from guidance import BASELINE, REPOSITORY, read_guidance


def package(origin: str | None, output: Path, format: str = "portable", *,
            system_source: Path | None = None, system_revision: str | None = None) -> None:
    if format not in ("portable", "claude-code"):
        raise ValueError("unsupported package format")
    if format == "portable" and origin is None:
        raise ValueError("portable format requires --instance")
    if origin is not None:
        validate_origin(origin)
    source = Path(__file__).resolve().parent
    target = output.resolve()
    if target == source or source in target.parents:
        raise ValueError("output must be outside the plugin source directory")
    if target.exists():
        raise ValueError("output already exists; choose a new directory")
    manifest = json.loads((source / "plugin.json").read_text())
    for field in ("name", "version", "description"):
        if not isinstance(manifest.get(field), str) or not manifest[field].strip():
            raise ValueError(f"manifest requires nonempty {field}")
    if system_source is None:
        raise ValueError("packaging requires --system-source with a local System checkout")
    if system_revision is None:
        pin = json.loads((source / "system-guidance.json").read_text())
        if pin.get("repository") != REPOSITORY:
            raise ValueError("Unexpected System guidance repository pin")
        system_revision = pin.get("revision", "")
    shared, receipt = read_guidance(system_source, system_revision)
    entry = (source / "skills/system-delivery/SKILL.md").read_bytes()
    header, body = entry.split(b"---", 2)[1:]
    entry = b"---" + header + b"---\n\n" + shared[BASELINE] + b"\n" + body.lstrip(b"\r\n")
    if format == "claude-code":
        adapter = {field: manifest[field] for field in ("name", "version", "description")}
        config = None
    else:
        config = json.loads((source / "mcp.json").read_text())
        config["mcpServers"]["system"]["url"] = origin.rstrip("/") + "/eve/v1/mcp"
    target.mkdir(parents=True)
    if config is None:
        (target / ".claude-plugin").mkdir()
        (target / ".claude-plugin/plugin.json").write_text(json.dumps(adapter, indent=2) + "\n")
    else:
        shutil.copy2(source / "plugin.json", target / "plugin.json")
        (target / "mcp.json").write_text(json.dumps(config, indent=2) + "\n")
    shutil.copytree(source / "skills", target / "skills")
    (target / "skills/system-delivery/SKILL.md").write_bytes(entry)
    for name, data in shared.items():
        if name == BASELINE:
            continue
        destination = target / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
    (target / "system-guidance.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")


def validate_origin(origin: str) -> None:
    parsed = urlsplit(origin)
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username
            or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/") or any(c.isspace() for c in origin)):
        raise ValueError("instance must be an HTTPS origin without credentials, path, query, or fragment")
    # Validate malformed ports before writing any files.
    _ = parsed.port


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instance")
    parser.add_argument("--format", choices=("portable", "claude-code"), default="portable")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--system-source", required=True, type=Path)
    parser.add_argument("--system-revision", help="Override the packaged immutable System revision pin")
    args = parser.parse_args()
    try:
        package(args.instance, args.output, args.format,
                system_source=args.system_source, system_revision=args.system_revision)
    except (ValueError, OSError) as error:
        parser.error(str(error))
