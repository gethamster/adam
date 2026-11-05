#!/usr/bin/env python3
"""Package an already-built Adam CLI without compiling it again."""
import argparse
import gzip
import hashlib
import json
import subprocess
from pathlib import Path
import tarfile

TARGETS = {'aarch64-apple-darwin', 'x86_64-apple-darwin', 'x86_64-unknown-linux-gnu', 'aarch64-unknown-linux-gnu'}


def package(binary, target, output):
    root = Path(__file__).resolve().parents[1]
    metadata = json.loads(subprocess.check_output(['cargo', 'metadata', '--offline', '--locked', '--no-deps', '--format-version', '1'], cwd=root))
    version = next(package['version'] for package in metadata['packages'] if package['name'] == 'adam-cli')
    if target not in TARGETS or not binary.is_file() or binary.is_symlink():
        raise ValueError('Choose a supported target and a regular built binary')
    name = f'adam-v{version}-{target}'
    files = {'adam': binary, 'README.md': root / 'README.md', 'LICENSE': root / 'LICENSE',
             'licenses/crossterm-LICENSE': root / 'vendor/crossterm/LICENSE',
             'licenses/openidconnect-LICENSE': root / 'vendor/openidconnect/LICENSE'}
    output.mkdir(parents=True, exist_ok=True)
    archive = output / (name + '.tar.gz')
    with archive.open('wb') as raw, gzip.GzipFile(fileobj=raw, filename='', mode='wb', mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode='w|', format=tarfile.USTAR_FORMAT) as bundle:
            for path, source in sorted(files.items()):
                info = tarfile.TarInfo(name + '/' + path)
                info.size = source.stat().st_size
                info.mode = 0o755 if path == 'adam' else 0o644
                info.mtime = 0
                with source.open('rb') as content:
                    bundle.addfile(info, content)
    with archive.open('rb') as source:
        checksum = hashlib.sha256()
        for chunk in iter(lambda: source.read(65536), b''):
            checksum.update(chunk)
        digest = checksum.hexdigest()
    (output / (archive.name + '.sha256')).write_text(f'{digest}  {archive.name}\n')
    return archive


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--target', choices=sorted(TARGETS), required=True)
    parser.add_argument('--output', type=Path, default=Path('dist'))
    args = parser.parse_args()
    print(package(args.binary, args.target, args.output))


if __name__ == '__main__':
    main()
