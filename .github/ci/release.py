"""Validate a clean release candidate without uploading or creating a tag."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import tomllib

from smoke import smoke


NAME = 'agent-runner-server'
PREVIOUS = '0.1.1'
PREVIOUS_HASH = '53808e70191b6a1f88b4cc08ca70934d9aa849ec4c5539fd487f786f7eb463a5'


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def install(source, prefix):
    subprocess.run(['cargo', '+1.89.0', 'install', '--locked', '--path', source,
                    '--root', prefix, '--bins'], check=True)
    version = tomllib.loads((source / 'Cargo.toml').read_text())['package']['version']
    assert output(prefix / 'bin/agent-runner-cli-helper', '--version') == f'agent-runner-cli-helper {version}'
    return prefix / 'bin' / NAME


def unpack(archive, dest, version):
    with tarfile.open(archive) as crate:
        crate.extractall(dest, filter='data')
    root = dest / f'{NAME}-{version}'
    manifest = tomllib.loads((root / 'Cargo.toml').read_text())['package']
    assert (manifest['name'], manifest['version']) == (NAME, version)
    return root


def candidate_source(dest):
    sha = output('git', 'rev-parse', 'HEAD')
    assert sha == os.environ['GITHUB_SHA']
    assert not output('git', 'status', '--porcelain'), 'package only a clean checkout'
    version = tomllib.loads(Path('Cargo.toml').read_text())['package']['version']
    assert version != PREVIOUS, 'select a distinct, reviewed upgrade baseline'
    command = ['cargo', 'package', '--locked', '--registry', 'crates-io']
    listed = set(output(*command, '--list').splitlines())
    tracked = set(output('git', 'ls-files').splitlines())
    assert listed <= tracked | {'Cargo.toml.orig', '.cargo_vcs_info.json'}, 'unexpected package input'
    required = {p for p in tracked if p.startswith(('src/', 'docs/', 'migrations/', 'examples/'))}
    required.update(['README.md', 'LICENSE-APACHE', 'Cargo.lock', 'Cargo.toml.orig', '.cargo_vcs_info.json'])
    assert required <= listed, required - listed
    # The installed archive, not a separate checkout build, is the release test subject.
    subprocess.run([*command, '--no-verify'], check=True)
    target = Path(json.loads(output('cargo', 'metadata', '--no-deps', '--format-version', '1'))['target_directory'])
    archive = target / 'package' / f'{NAME}-{version}.crate'
    print('Candidate SHA256:', hashlib.sha256(archive.read_bytes()).hexdigest())
    source = unpack(archive, dest, version)
    actual = {str(f.relative_to(source)) for f in source.rglob('*') if f.is_file()}
    assert actual == listed, actual ^ listed
    vcs = json.loads((source / '.cargo_vcs_info.json').read_text())['git']
    assert vcs['sha1'] == sha and not vcs.get('dirty')
    assert (source / 'Cargo.toml.orig').read_bytes() == Path('Cargo.toml').read_bytes()
    assert (source / 'Cargo.lock').read_bytes() == Path('Cargo.lock').read_bytes()
    return source


def main(prefix):
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        source = candidate_source(work)
        binary = install(source, prefix)
        smoke(binary, source=source)
        archive = work / 'previous.crate'
        url = f'https://static.crates.io/crates/{NAME}/{NAME}-{PREVIOUS}.crate'
        subprocess.run(['curl', '--proto', '=https', '-fsSL', '--max-time', '60', '-o', archive, url], check=True)
        assert hashlib.sha256(archive.read_bytes()).hexdigest() == PREVIOUS_HASH, 'baseline checksum mismatch'
        previous = install(unpack(archive, work, PREVIOUS), work / 'previous')
        smoke(binary, previous, source)


if __name__ == '__main__':
    main(Path(sys.argv[1]).resolve())
