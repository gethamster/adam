"""Read the portable System guidance from one immutable local Git revision."""
from __future__ import annotations

import hashlib
import io
from pathlib import Path, PurePosixPath
import posixpath
import re
import subprocess
import tarfile
from urllib.parse import unquote, urlsplit

REPOSITORY = 'https://github.com/gethamster/system.git'
AGENT = 'apps/agent/agent/'
BASELINE = 'operating-principles.md'


def git(source: Path, *arguments: str) -> bytes:
    result = subprocess.run(['git', '-C', str(source), *arguments], capture_output=True)
    if result.returncode:
        raise ValueError('System guidance revision is unavailable in the supplied repository')
    return result.stdout


def markdown(data: bytes, name: str) -> str:
    try:
        text = data.decode('utf-8')
    except UnicodeDecodeError as error:
        raise ValueError(f'Guidance Markdown must be UTF-8: {name}') from error
    if not text.strip():
        raise ValueError(f'Guidance Markdown is empty: {name}')
    return text


def skill_header(data: bytes, name: str) -> None:
    text = markdown(data, name)
    header = re.match(r'\A---\r?\n(.*?)\r?\n---(?:\r?\n|$)', text, re.S)
    if not header:
        raise ValueError(f'Skill requires YAML frontmatter: {name}')
    fields = dict(re.findall(r'^([a-z_-]+):[ \t]*(.+)$', header[1], re.M))
    if fields.get('name', '').strip('\"\'') != PurePosixPath(name).parent.name:
        raise ValueError(f'Skill name must match its directory: {name}')
    if not fields.get('description', '').strip('\"\''):
        raise ValueError(f'Skill requires a description: {name}')


def validate_links(files: dict[str, bytes]) -> None:
    for name, data in files.items():
        if not name.endswith('.md'):
            continue
        text = markdown(data, name)
        for target in re.findall(r'\[[^\]]*\]\(([^)]+)\)', text):
            reference = urlsplit(target.strip().split(' ', 1)[0])
            if reference.scheme or reference.netloc or not reference.path:
                continue
            destination = posixpath.normpath(posixpath.join(posixpath.dirname(name), unquote(reference.path)))
            if reference.path.startswith('/') or destination not in files:
                raise ValueError(f'Unresolved guidance reference in {name}: {reference.path}')


def read_guidance(source: Path, revision: str) -> tuple[dict[str, bytes], dict]:
    if not re.fullmatch(r'[0-9a-f]{40}', revision):
        raise ValueError('System guidance requires a full immutable commit SHA')
    remote = git(source, 'remote', 'get-url', 'origin').decode().strip()
    if remote not in (REPOSITORY, REPOSITORY.removesuffix('.git'),
                      'git@github.com:gethamster/system.git', 'ssh://git@github.com/gethamster/system.git'):
        raise ValueError('Guidance source must be the gethamster/system repository')
    resolved = git(source, 'rev-parse', '--verify', revision + '^{commit}').decode().strip()
    if resolved != revision:
        raise ValueError('System guidance revision must identify a commit')
    archive = git(source, 'archive', '--format=tar', revision, '--', AGENT + BASELINE, AGENT + 'skills')
    files = {}
    with tarfile.open(fileobj=io.BytesIO(archive), mode='r:') as bundle:
        for member in bundle.getmembers():
            if member.isdir():
                continue
            if not member.isfile() or not member.name.startswith(AGENT):
                raise ValueError('Guidance contains a link or non-regular file')
            name = member.name[len(AGENT):]
            path = PurePosixPath(name)
            if path.is_absolute() or '..' in path.parts:
                raise ValueError('Guidance contains an unsafe path')
            if name != BASELINE:
                if len(path.parts) < 3 or path.parts[0] != 'skills' or path.parts[1] == 'upstream-maintenance':
                    continue
                if not re.fullmatch(r'[a-z0-9]+(?:-[a-z0-9]+)*', path.parts[1]) or path.parts[1] == 'system-delivery':
                    raise ValueError('Invalid or conflicting shared skill name')
            stream = bundle.extractfile(member)
            if stream is None:
                raise ValueError('Guidance file cannot be read')
            files[name] = stream.read()
    if BASELINE not in files:
        raise ValueError('System revision lacks the shared operating principles')
    markdown(files[BASELINE], BASELINE)
    names = {PurePosixPath(name).parts[1] for name in files if name.startswith('skills/')}
    if not names:
        raise ValueError('System revision lacks portable skills')
    for name in names:
        path = f'skills/{name}/SKILL.md'
        if path not in files:
            raise ValueError(f'Shared skill lacks SKILL.md: {name}')
        skill_header(files[path], path)
    validate_links(files)
    receipt = {'repository': REPOSITORY, 'revision': revision,
               'files': {name: hashlib.sha256(data).hexdigest() for name, data in sorted(files.items())}}
    return files, receipt
