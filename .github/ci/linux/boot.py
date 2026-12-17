"""Boot a bounded, networkless Linux guest with an ephemeral systemd root."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import tempfile


HERE = Path(__file__).resolve().parent
DEBIAN = 'https://snapshot.debian.org/archive/debian/20260915T000000Z/'
SAMPLES = json.loads((HERE / 'kernels.json').read_text())


def extract(url, digest, dest):
    archive = dest.parent / 'input.deb'
    sp.run(['curl', '--proto', '=https', '-fsSL', '--max-time', '60', '-o', archive, url], check=True)
    if hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
        raise ValueError(f'checksum mismatch for {url}')
    sp.run(['dpkg-deb', '-x', archive, dest], check=True)
    archive.unlink()


def userspace(stage, root):
    # Extract without maintainer scripts. Copy no host configuration, keys or mounts.
    for line in (HERE / 'trixie.sha256').read_text().splitlines():
        digest, path = line.split()
        extract(DEBIAN + path, digest, stage)
    for path in ('bin', 'proc', 'sys', 'dev', 'tmp', 'run', 'root', 'sbin', 'var/log',
                 'var/lib', 'etc/systemd/system', 'data/work', 'data/owner', 'data/.claude'):
        (root / path).mkdir(parents=True, exist_ok=True)
    for path in ('usr/bin/busybox', 'usr/bin/jq', 'usr/bin/systemctl',
                 'usr/lib/systemd/systemd', 'usr/lib/systemd/systemd-executor'):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(stage / path, root / path)
    (root / 'bin/sh').symlink_to('../usr/bin/busybox')
    (root / 'lib').symlink_to('usr/lib')
    (root / 'lib64').symlink_to('usr/lib64')
    for name in ('usr/lib64', 'usr/lib/x86_64-linux-gnu'):
        shutil.copytree(stage / name, root / name, symlinks=True)
    (root / 'etc/os-release').write_text('ID=debian\nVERSION_ID=13\n')
    (root / 'etc/passwd').write_text('root:x:0:0::/root:/bin/sh\nagent-runner:x:1000:1000::/data:/bin/sh\n')
    (root / 'etc/group').write_text('root:x:0:\nagent-runner:x:1000:\n')
    for name in ('init', 'check', 'fixture', 'suite'):
        shutil.copyfile(HERE / f'{name}.sh', root / name)
        (root / name).chmod(0o755)


def configure(root):
    config = json.loads(Path('examples/configs/dummy.json').read_text())
    config['run'].update(max_workers=2, run_timeout_ms=45000, cleanup_grace_ms=7000, queue_timeout_ms=3000)
    config['transport'].update(request_timeout_ms=10000, connection_idle_timeout_ms=15000,
                               shutdown_grace_ms=15000)
    config['workspaces'] = {'ownership_directory': 'owner', 'entries': [
        {'id': 'work', 'revision': 'v1', 'access': 'exclusive',
         'location': {'kind': 'existing', 'path': 'work'}}]}
    # Exercise the real supervisor via an existing adapter, never an installed agent.
    cli = json.loads(Path('examples/cli-profiles/claude-linux.json').read_text())
    cli.update(program='/fixture', helper_program='/bin/agent-runner-cli-helper',
               compatibility='process-fixture', version={'args': ['--version'], 'expected_stdout': 'fixture-1'})
    config['profiles'].append({'profile_id': 'worker', 'revision': 'fixture1', 'workspaces': ['work'],
                               'max_input_bytes': 4096, 'resource_group': 'pool', 'cli': cli})
    config['profiles'][0]['resource_group'] = 'pool'
    config['clients'][0]['profiles'].append('worker')
    config['clients'][0]['scopes'].append('operations_read')
    config['resource_groups'] = [{'id': 'pool', 'max_concurrent': 1}]
    (root / 'data/config.json').write_text(json.dumps(config))

    units = root / 'etc/systemd/system'
    for target in ('basic', 'sysinit', 'sockets', 'paths', 'timers', 'local-fs', 'shutdown'):
        (units / f'{target}.target').write_text(f'[Unit]\nDescription={target}\nDefaultDependencies=no\n')
    service = Path('examples/agent-runner.service').read_text()
    service = service.replace('/usr/local/bin/', '/bin/').replace('/etc/agent-runner/', '/data/')
    service = service.replace('/var/lib/agent-runner', '/data')
    common = 'Delegate=yes\nEnvironment=AGENT_RUNNER_CGROUP_V2=1\nStandardOutput=tty\nStandardError=inherit\n'
    (units / 'agent-runner.service').write_text(service + '\n[Service]\n' + common + 'ExecStartPre=/suite probe\n')
    for mode in ('tests', 'filtered'):
        unit = ('[Unit]\nDescription=Non-root supervision tests\n[Service]\n'
                'Type=oneshot\nUser=agent-runner\nGroup=agent-runner\n'
                f'Environment=HOME=/data\nExecStart=/suite {mode}\n' + common)
        if mode == 'filtered':
            unit += 'SystemCallFilter=~reboot\n'
        (units / f'{mode}.service').write_text(unit)
    (units / 'check.service').write_text('[Unit]\nDescription=Guest checks\nDefaultDependencies=no\n'
                                        '[Service]\nType=oneshot\nStandardOutput=tty\nStandardError=inherit\n'
                                        'ExecStart=/check\nExecStopPost=/usr/bin/busybox poweroff -f\nTimeoutStartSec=135s\n')


def binaries(root, bindir):
    output = sp.check_output(['cargo', 'test', '--locked', '--test', 'process_supervisor',
                              '--no-run', '--message-format=json'], text=True)
    artifacts = [json.loads(line) for line in output.splitlines()]
    test, = [Path(a['executable']) for a in artifacts if a.get('executable')
             and a['target']['name'] == 'process_supervisor']
    for name in ('agent-runner-server', 'agent-runner-cli-helper', 'supervisor-tests'):
        source = test if name == 'supervisor-tests' else bindir / name
        dest = root / 'bin' / name
        sp.run(['strip', '-o', dest, source], check=True)
        dest.chmod(0o755)


def boot(work, root, sample):
    kernel = SAMPLES[sample]
    print('Guest:', sample, kernel['release'], kernel['sha256'], flush=True)
    extract(kernel['url'], kernel['sha256'], work / sample)
    image = work / sample / 'boot' / ('vmlinuz-' + kernel['release'])
    (root / 'sample').write_text(sample + '\n')
    (root / 'release').write_text(kernel['release'] + '\n')
    paths = sp.check_output(['find', '.', '-print0'], cwd=root)
    with (work / 'initrd').open('wb') as out:
        sp.run(['cpio', '--null', '-o', '-H', 'newc', '--owner=0:0'], cwd=root,
               input=paths, stdout=out, check=True)
    cmd = ['qemu-system-x86_64', '-accel', 'tcg', '-cpu', 'max', '-m', '512M', '-smp', '1',
           '-nodefaults', '-display', 'none', '-serial', 'stdio', '-nic', 'none', '-no-reboot',
           '-kernel', image, '-initrd', work / 'initrd', '-append',
           'console=ttyS0 quiet panic=1 systemd.unit=check.service systemd.log_target=console '
           'systemd.show_status=error rdinit=/init']
    with tempfile.TemporaryFile() as log:
        try:
            sp.run(cmd, timeout=180, stdin=sp.DEVNULL, stdout=log, stderr=sp.STDOUT, check=True)
        finally:
            log.seek(0)
            lines = log.read().decode(errors='replace').splitlines()
            for line in lines:
                if line.strip():
                    print('guest |', line)
    if lines.count('CHECK_FINISHED ' + sample) != 1:
        raise RuntimeError('guest did not complete the requested checks')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('bindir', type=Path)
    parser.add_argument('samples', nargs='+', choices=SAMPLES)
    args = parser.parse_args()
    if len(set(args.samples)) != len(args.samples) or len(args.samples) > 2:
        parser.error('expected one or two distinct samples')
    os.umask(0o022)  # Guest system files must be traversable by the unprivileged unit.
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        root = work / 'root'
        userspace(work / 'trixie', root)
        configure(root)
        binaries(root, args.bindir)
        for sample in args.samples:
            boot(work, root, sample)


if __name__ == '__main__':
    main()
