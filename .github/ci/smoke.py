"""Exercise the documented dummy contract and, optionally, reopen a previous DB."""

from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time


if not __debug__:
    raise RuntimeError('CI checks require assertions')


def host_probe():
    # Signal zero checks permissions without delivering a signal. Only probe our own group.
    with subprocess.Popen(['/bin/sleep', '5'], start_new_session=True) as child:
        try:
            fd = os.pidfd_open(child.pid)
            try:
                signal.pidfd_send_signal(fd, 0)
                signal.pidfd_send_signal(fd, 0, None, 1 << 2)  # PIDFD_SIGNAL_PROCESS_GROUP
            finally:
                os.close(fd)
        finally:
            child.terminate()
    print('Host native group signal available:', os.uname().release)


@contextmanager
def serve(binary, root, port, token):
    def request(path, body=None, expected=200):
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=3)
        try:
            conn.request('GET' if body is None else 'POST', '/v1/' + path,
                         None if body is None else json.dumps(body),
                         {'Authorization': 'Bearer local.' + token, 'Content-Type': 'application/json'})
            response = conn.getresponse()
            data = json.load(response)
            assert response.status == expected, (path, response.status, data.get('error'))
            return data
        finally:
            conn.close()

    with subprocess.Popen([binary, '--config', 'config.json'], cwd=root,
                          env={'HOME': str(root), 'PATH': '/usr/bin:/bin'}) as process:
        try:
            for _ in range(100):
                assert process.poll() is None, 'daemon exited during setup'
                try:
                    request('agents')
                    break
                except ConnectionRefusedError:
                    time.sleep(.05)
            else:
                raise TimeoutError('daemon did not listen')
            yield request
        finally:
            process.terminate()
            try:
                assert process.wait(timeout=8) == 0
            except subprocess.TimeoutExpired:
                process.kill()
                raise


def observe(request, receipt):
    path = 'runs/' + receipt['run_id']
    for _ in range(100):
        state = request(path)['state']
        if state not in ('queued', 'preparing', 'running'):
            break
        time.sleep(.05)
    assert state == 'succeeded', state
    result = request(path + '/result')
    assert result['availability'] == 'available' and result['encoding'] == 'utf8'
    assert json.loads(result['data'])['details']['outcome']['output'] == 'Scripted dummy output'
    evidence = request(path + '/evidence')
    metadata = request(path + '/metadata')
    assert evidence['evidence'] and metadata['recorded']
    return result, evidence, metadata


def smoke(candidate, previous=None, source=Path('.')):
    with tempfile.TemporaryDirectory(dir='/tmp') as tmp:
        root = Path(tmp)
        cfg = json.loads((source / 'examples/configs/dummy.json').read_text())
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        cfg['listen'] = f'127.0.0.1:{port}'
        token = secrets.token_hex(32)
        (root / 'client-secret').write_text(token)
        (root / 'client-secret').chmod(0o600)
        if previous:
            key = secrets.token_hex(32)
            digest = root / 'digest'
            digest.write_text(key)
            digest.chmod(0o600)
            cfg['retention'] = {'input_retention_ms': 600000, 'request_digest_key_file': 'digest'}
            cfg['resource_groups'] = [{'id': 'pool', 'max_concurrent': 1}]
            cfg['profiles'][0]['resource_group'] = 'pool'
            for name in ('owner', 'work'):
                (root / name).mkdir(mode=0o700)
            cfg['workspaces'] = {'ownership_directory': 'owner', 'entries': [
                {'id': 'scratch', 'revision': 'v1', 'access': 'exclusive',
                 'location': {'kind': 'existing', 'path': 'work'}}]}
        (root / 'config.json').write_text(json.dumps(cfg))
        body = {'profile_id': 'dummy', 'workspace_id': 'scratch',
                'idempotency_key': 'first', 'input': {'request': 'hello'}}
        with serve(previous or candidate, root, port, token) as request:
            first = request('runs', body, 202)
            assert first['replay'] is False
            original = observe(request, first)

        def storage(ok):
            check = subprocess.run([candidate, '--config', 'config.json', 'doctor', '--storage', '--json'],
                                   cwd=root, capture_output=True, timeout=8)
            data = json.loads(check.stdout)
            assert check.returncode == int(not ok) and data['ok'] is ok, data
            if not ok:
                assert any(c.get('reason') == 'input_policy_unverified' for c in data['checks']), data

        if previous:
            digest.write_text(secrets.token_hex(32))
            storage(False)
            digest.write_text(key)
        storage(True)
        with serve(candidate, root, port, token) as request:
            replay = request('runs', body)
            assert replay['replay'] is True
            assert all(replay[k] == first[k] for k in ('run_id', 'session_id'))
            assert observe(request, replay) == original
            conflict = request('runs', {**body, 'input': {'request': 'changed'}}, 409)
            assert conflict['error']['code'] == 'idempotency_conflict'
            follow = request('runs', {**body, 'idempotency_key': 'next',
                                      'session': {'mode': 'resume', 'session_id': first['session_id']}}, 202)
            assert follow['session_id'] == first['session_id'] and follow['run_id'] != first['run_id']
            observe(request, follow)
        storage(True)
        with sqlite3.connect((root / cfg['database']).as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
            assert not db.execute('PRAGMA foreign_key_check').fetchall()
        print('Upgrade' if previous else 'Dummy', 'OK: 202, output, restart, 200 replay, 409, resume, integrity')


if __name__ == '__main__':
    host_probe()
    smoke(Path(sys.argv[1]).resolve() / 'agent-runner-server')
