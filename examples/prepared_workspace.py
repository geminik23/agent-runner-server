"""A loopback REST caller for a disposable, Dummy-only Agent Runner 0.2.0 instance."""

import argparse
from contextlib import contextmanager
from http.client import HTTPConnection
import json
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def configure(root, port):
    config = json.loads(Path(__file__).with_name('configs').joinpath('dummy.json').read_text())
    (root / 'owner').mkdir(mode=0o700)
    (root / 'jobs').mkdir(mode=0o755)
    secret = secrets.token_hex(32)
    (root / 'client-secret').write_text(secret)
    (root / 'client-secret').chmod(0o600)
    config['listen'] = f'127.0.0.1:{port}'
    client = config['clients'][0]
    client['scopes'].append('workspace_manage')
    client['managed_workspace_ids'] = ['analysis']
    config['profiles'][0]['workspaces'] = ['analysis']
    config['workspaces'] = {
        'ownership_directory': 'owner',
        'entries': [{
            'id': 'analysis', 'revision': 'policy1', 'access': 'exclusive',
            'location': {
                'kind': 'prepared', 'root': 'jobs', 'owner_id': client['owner_id'],
                'client_id': client['client_id'], 'max_active': 2, 'max_history': 8,
            },
        }],
    }
    (root / 'config.json').write_text(json.dumps(config))
    return {'Authorization': f'Bearer local.{secret}', 'Content-Type': 'application/json'}


@contextmanager
def daemon(binary, root):
    process = subprocess.Popen([binary, '--config', 'config.json'], cwd=root,
                               env={'HOME': str(root), 'PATH': '/usr/bin:/bin'})
    try:
        yield process
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            code = process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise
        require(code == 0, f'daemon exited with status {code}')


def wait_for(read, ready, label):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        value = read()
        if ready(value):
            return value
        time.sleep(0.05)
    raise TimeoutError(label)


def run(binary, root):
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    headers = configure(root, port)

    def api(path, body=None, expected=200):
        conn = HTTPConnection('127.0.0.1', port, timeout=3)
        try:
            conn.request('GET' if body is None else 'POST', '/v1/' + path,
                         None if body is None else json.dumps(body), headers)
            response = conn.getresponse()
            data = json.load(response)
            require(response.status == expected, f'{path}: HTTP {response.status}: {data.get("error")}')
            return data
        finally:
            conn.close()

    def listening():
        require(process.poll() is None, 'daemon stopped during startup')
        try:
            api('agents')
            return True
        except ConnectionRefusedError:
            return False

    def result(receipt):
        path = 'runs/' + receipt['run_id']
        state = wait_for(lambda: api(path)['state'],
                         lambda s: s in ('succeeded', 'failed', 'cancelled', 'interrupted', 'timed_out'),
                         'run did not finish')
        require(state == 'succeeded', f'{path}: {state}')
        output = json.loads(api(path + '/result')['data'])['details']['outcome']['output']
        require(output == 'Scripted dummy output', 'unexpected Dummy result')
        print(f'{receipt["run_id"]}: {output}')

    child = root / 'jobs' / 'incident-42'
    saved = root / 'original-request.json'
    registration = {'workspace_id': 'analysis', 'directory': child.name,
                    'registration_key': 'register-42', 'preparation_revision': 'snapshot-42'}
    with daemon(binary, root) as process:
        wait_for(listening, bool, 'startup')
        child.mkdir()
        (child / 'incident.txt').write_text('Example: the import stopped after row 42.\n')
        entry = api('workspaces', registration)
        require(entry['state'] == 'ready', 'registration not ready')
        ref = entry['workspace_ref']
        print('Registered:', ref)
        # Keep the request outside the directory that will be handed back.
        saved.write_text(json.dumps({
            'profile_id': 'dummy', 'workspace_id': 'analysis', 'workspace_ref': ref,
            'idempotency_key': 'review-42', 'input': {'request': 'Review incident.txt.'},
        }))
        first = api('runs', json.loads(saved.read_text()), 202)
        require(first['replay'] is False, 'expected a fresh run')
        result(first)

    with daemon(binary, root) as process:
        wait_for(listening, bool, 'restart')
        request = json.loads(saved.read_text())
        recovered = api('runs', request)
        require(recovered['replay'] and recovered['run_id'] == first['run_id'], 'replay mismatch')
        print('Replay after restart: same run')
        follow = dict(request, idempotency_key='follow-42', input={'request': 'What should we check next?'},
                      session={'mode': 'resume', 'session_id': recovered['session_id']})
        second = api('runs', follow, 202)
        require(second['session_id'] == first['session_id'] and second['run_id'] != first['run_id'],
                'resume must start a different run in the original session')
        result(second)
        print('Resume: new run, same session')

        path = 'workspaces/' + ref
        wait_for(lambda: api(path)['blockers'], lambda reasons: not reasons, 'workspace still blocked')
        # A status read is not a release. Only an explicit handback ends future use.
        released = api(path + '/release', {'confirm_end_sessions': True})
        require(released['state'] == 'released' and released['workspace_ref'] == ref, 'not released')
        require((child / 'incident.txt').is_file(), 'the runner must not delete caller files')
        (child / 'incident.txt').unlink()
        child.rmdir()
        require(api('runs', request)['run_id'] == first['run_id'], 'lost historical receipt')
        denied = api('runs', dict(follow, idempotency_key='after-release'), 409)
        require(denied['error']['code'] == 'workspace_released', 'unexpected rejection')
        print('Released: receipt preserved, new turn rejected (409 workspace_released)')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--server', default='agent-runner-server', help='server executable or path')
    binary = shutil.which(parser.parse_args().server)
    if not binary:
        parser.error('server not found; use --server with the built executable')
    root = Path(tempfile.mkdtemp(prefix='runner-demo-', dir='/tmp'))
    try:
        run(Path(binary).resolve(), root)
    except BaseException:
        print(f'Demo stopped. Preserve this private directory for inspection: {root}')
        raise
    else:
        shutil.rmtree(root)
