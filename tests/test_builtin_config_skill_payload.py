"""Exercise the shipped Skill, not a copy in a developer's installation."""
from __future__ import annotations

import json
import os
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import pytest

from agent_runtime.skill.builtin_skill_installer import (
    BUILTIN_CONFIG_MANAGEMENT_SKILL_ID,
    BUILTIN_ONBOARDING_GUIDE_SKILL_ID,
    BuiltinSkillInstaller,
)
from agent_runtime.skill.infrastructure.filesystem_skill_repository import FilesystemSkillRepository


BUNDLE = Path(__file__).resolve().parents[1] / 'builtin-skills' / BUILTIN_CONFIG_MANAGEMENT_SKILL_ID
ONBOARDING_BUNDLE = Path(__file__).resolve().parents[1] / 'builtin-skills' / BUILTIN_ONBOARDING_GUIDE_SKILL_ID
CLI = BUNDLE / 'scripts' / 'manage-config.mjs'
REGISTRY = '/api/image-generation/llm-registry/'
SETTINGS = '/api/image-generation/settings'


def test_real_package_is_discoverable_offline_and_never_overwrites_existing(tmp_path):
    installer = BuiltinSkillInstaller(source_root=BUNDLE.parent)
    target = tmp_path / BUNDLE.name
    onboarding_target = tmp_path / ONBOARDING_BUNDLE.name
    results = installer.install_all(tmp_path)
    assert [r.skill_id for r in results] == [BUILTIN_CONFIG_MANAGEMENT_SKILL_ID, BUILTIN_ONBOARDING_GUIDE_SKILL_ID]
    assert [r.status for r in results] == ['installed', 'installed']
    repo = FilesystemSkillRepository(lambda: str(tmp_path))
    skill = repo.get_by_id(BUILTIN_CONFIG_MANAGEMENT_SKILL_ID)
    onboarding_skill = repo.get_by_id(BUILTIN_ONBOARDING_GUIDE_SKILL_ID)
    assert skill.metadata['version'] and 'backend Runtime contention' in skill.description
    assert onboarding_skill.metadata['version'] and 'usage-guide' in onboarding_skill.description
    assert (target / 'references/log-diagnostics.md').is_file()
    assert (target / 'references/llm-image-web-config.md').is_file()
    assert (target / 'references/mcp-and-oss-config.md').is_file()
    assert all((target / 'examples' / f'image-{kind}.json').is_file() for kind in ('model','provider','policy','settings'))
    for ref in ('product-guide.md', 'setup-codebase-rag.md', 'setup-lacp.md', 'orchestration-blueprints.md'):
        assert (onboarding_target / 'references' / ref).is_file()
    files = lambda root: {p.relative_to(root): p.read_bytes() for p in root.rglob('*') if p.is_file()}
    assert files(target) == files(BUNDLE)
    assert files(onboarding_target) == files(ONBOARDING_BUNDLE)
    custom = target / 'SKILL.md'
    custom.write_text('user customization', encoding='utf-8')
    assert installer.install_all(tmp_path)[0].status == 'unchanged'
    assert custom.read_text(encoding='utf-8') == 'user customization'


@pytest.fixture(scope='module')
def endpoint():
    # CLI uses a real HTTP request, but the endpoint is ephemeral loopback only.
    class Handler(BaseHTTPRequestHandler):
        def handle_request(self):
            data = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            reply = json.dumps({'method': self.command, 'path': self.path,
                                'authenticated': self.headers.get('Authorization') == 'Bearer fixture-only',
                                'body': json.loads(data) if data else None}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = handle_request

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            yield f'http://127.0.0.1:{http.server_port}'
        finally:
            http.shutdown()
            worker.join(5)


def invoke(endpoint, *args):
    return subprocess.run(['node', str(CLI), *args, '--runtime-url', endpoint, '--token-stdin'],
                          cwd=BUNDLE, input='fixture-only\n', capture_output=True, encoding='utf-8', timeout=10)


@pytest.mark.parametrize(('resource','collection'), [
    ('image-model','models'), ('image-provider','providers'), ('image-policy','execution-policies'),
])
def test_image_registries_use_image_only_collections_and_keyed_put(endpoint, resource, collection):
    listed = invoke(endpoint, resource, 'list')
    assert listed.returncode == 0, listed.stderr
    base = REGISTRY + collection
    assert json.loads(listed.stdout) == dict(method='GET', path=base, authenticated=True, body=None)
    example = f'examples/{resource}.json'
    saved = invoke(endpoint, resource, 'create', '--id', 'example', '--file', example)
    assert saved.returncode == 0, saved.stderr
    assert json.loads(saved.stdout) == dict(method='PUT', path=base+'/example', authenticated=True,
                                           body=json.loads((BUNDLE / example).read_text(encoding='utf-8')))


@pytest.mark.parametrize(('args','method','path','example'), [
    (['image-settings','get'], 'GET', SETTINGS, None),
    (['image-settings','list'], 'GET', SETTINGS, None),
    (['image-settings','update','--file','examples/image-settings.json'], 'PUT', SETTINGS, 'image-settings'),
    (['image-policy','resolved','--id','demo'], 'GET', REGISTRY+'execution-policies/demo/resolved', None),
    (['llm-model','list'], 'GET', '/api/llm-registry/models?summary=true', None),
])
def test_singleton_policy_and_general_registry_are_not_conflated(endpoint, args, method, path, example):
    result = invoke(endpoint, *args)
    assert result.returncode == 0, result.stderr
    expected = json.loads((BUNDLE / 'examples' / f'{example}.json').read_text(encoding='utf-8')) if example else None
    assert json.loads(result.stdout) == dict(method=method, path=path, authenticated=True, body=expected)


@pytest.mark.parametrize(('args','message'), [
    (['image-settings','get','--id','example'], 'singleton'),
    (['image-settings','get','--sub-path','extra'], 'singleton'),
    (['image-settings','delete'], 'supports only'),
    (['image-policy','create','--file','examples/image-policy.json'], 'requires --id'),
    (['tool','create'], 'read-only'),
    (['skill','update','--id','example'], 'read-only'),
    (['system-settings','update','--file','examples/skill-settings.json'], 'read-only'),
    (['lacp-status','update','--file','examples/lacp-settings.json'], 'read-only'),
    (['skill-settings','update','--id','extra','--file','examples/skill-settings.json'], 'singleton'),
    (['web-tools','update'], 'requires --file'),
    (['skill-group','update','--file','examples/skill-settings.json'], 'requires --id'),
])
def test_invalid_or_read_only_requests_fail_before_network(endpoint, args, message):
    result = invoke(endpoint, *args)
    assert result.returncode != 0 and message in json.loads(result.stderr)['error']
    assert 'fixture-only' not in result.stderr


@pytest.mark.parametrize(('args','method','path','example'), [
    (['skill-settings','get'], 'GET', '/api/skills/settings', None),
    (['skill-settings','update','--file','examples/skill-settings.json'], 'PUT', '/api/skills/settings', 'skill-settings'),
    (['skill','refresh'], 'POST', '/api/skills/refresh', None),
    (['skill-group','update','--id','my-skill','--file','examples/skill-settings.json'], 'PATCH', '/api/skills/my-skill/group', 'skill-settings'),
    (['web-tools','get'], 'GET', '/api/web-tools/settings', None),
    (['web-tools','update','--file','examples/web-tools-settings.json'], 'PUT', '/api/web-tools/settings', 'web-tools-settings'),
    (['web-tools','test'], 'POST', '/api/web-tools/test', None),
    (['object-storage','get'], 'GET', '/api/file-resources/object-storage-settings', None),
    (['object-storage','update','--file','examples/object-storage-settings.json'], 'PUT', '/api/file-resources/object-storage-settings', 'object-storage-settings'),
    (['lacp-settings','get'], 'GET', '/api/lacp/settings', None),
    (['lacp-settings','update','--file','examples/lacp-settings.json'], 'PUT', '/api/lacp/settings', 'lacp-settings'),
    (['lacp-status','get'], 'GET', '/api/lacp/status', None),
    (['system-settings','get'], 'GET', '/api/system-settings', None),
    (['llm-metadata','get'], 'GET', '/api/llm-registry/metadata', None),
    (['image-responses-models','get'], 'GET', '/api/image-generation/responses-model-options', None),
    (['image-settings','test'], 'POST', '/api/image-generation/test', None),
    (['llm-policy','test','--id','demo'], 'POST', '/api/llm-registry/execution-policies/demo/test', None),
    (['mcp','connect','--id','codebase-rag'], 'POST', '/api/mcp-config/codebase-rag/connect', None),
    (['mcp','test','--id','codebase-rag'], 'POST', '/api/mcp/codebase-rag/test', None),
    (['mcp','inspect','--id','codebase-rag'], 'GET', '/api/mcp/codebase-rag/inspect', None),
    (['mcp','tools','--id','codebase-rag'], 'GET', '/api/mcp/codebase-rag/tools', None),
])
def test_new_onboarding_resources_and_actions_route_correctly(endpoint, args, method, path, example):
    result = invoke(endpoint, *args)
    assert result.returncode == 0, result.stderr
    expected = json.loads((BUNDLE / 'examples' / f'{example}.json').read_text(encoding='utf-8')) if example else None
    assert json.loads(result.stdout) == dict(method=method, path=path, authenticated=True, body=expected)


def test_object_storage_test_composite_uploads_and_cleans_up():
    calls = []

    class OssProbeHandler(BaseHTTPRequestHandler):
        def handle_request(self):
            data = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            calls.append((self.command, self.path, json.loads(data) if data else None))
            if self.command == 'POST' and self.path == '/api/file-resources':
                reply = json.dumps({
                    'resources': [{
                        'resource_id': 'res_probe_1',
                        'object_storage_status': 'succeeded',
                        'object_storage_url': 'https://example.oss-cn-hongkong.aliyuncs.com/probe.png',
                        'degraded_reason': None,
                    }]
                }).encode()
            elif self.command == 'DELETE' and self.path == '/api/file-resources/res_probe_1':
                reply = json.dumps({'resource_id': 'res_probe_1', 'oss_deleted': True}).encode()
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        do_POST = do_DELETE = handle_request

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(('127.0.0.1', 0), OssProbeHandler) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            url = f'http://127.0.0.1:{http.server_port}'
            res = invoke(url, 'object-storage', 'test')
            assert res.returncode == 0, res.stderr
            payload = json.loads(res.stdout)
            assert payload['success'] is True
            assert payload['object_storage_status'] == 'succeeded'
            assert payload['cleaned'] is True
            assert len(calls) == 2
            assert calls[0][0] == 'POST' and calls[0][1] == '/api/file-resources'
            assert calls[1][0] == 'DELETE' and calls[1][1] == '/api/file-resources/res_probe_1'
        finally:
            http.shutdown()
            worker.join(5)


def test_auth_login_session_reuse_and_logout_lifecycle(tmp_path: Path) -> None:
    events: list[tuple[str, str, str | None]] = []

    class SessionHandler(BaseHTTPRequestHandler):
        def handle_request(self):
            length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(length)) if length else None
            events.append((self.command, self.path, self.headers.get('Authorization')))
            if self.command == 'POST' and self.path == '/api/auth/login':
                assert body['username'] == 'alice'
                assert body['password'] == 's3cr3t!'
                reply = json.dumps({'access_token': 'session-tok-123'}).encode()
            elif self.command == 'POST' and self.path == '/api/auth/logout':
                reply = json.dumps({'ok': True}).encode()
            elif self.command == 'GET' and self.path == '/api/agents?summary=true':
                assert self.headers.get('Authorization') == 'Bearer session-tok-123'
                reply = json.dumps({'agents': []}).encode()
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        do_GET = do_POST = handle_request

        def log_message(self, *args):
            pass

    login_file = tmp_path / 'login.properties'
    login_file.write_text('username=alice\npassword=s3cr3t!\n', encoding='utf-8')
    session_file = tmp_path / 'session.json'

    with ThreadingHTTPServer(('127.0.0.1', 0), SessionHandler) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            url = f'http://127.0.0.1:{http.server_port}'
            login_res = subprocess.run(
                [
                    'node', str(CLI), 'auth', 'login',
                    '--runtime-url', url,
                    '--login-file', str(login_file),
                    '--session-file', str(session_file),
                    '--delete-login-file',
                ],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert login_res.returncode == 0, login_res.stderr
            assert 'session-tok-123' not in login_res.stdout
            assert 's3cr3t!' not in login_res.stdout
            assert not login_file.exists()
            assert session_file.is_file()
            login_data = json.loads(login_res.stdout)
            assert login_data['status'] == 'logged_in'
            assert login_data['login_file_deleted'] is True

            # Subsequent call reuses session token without triggering /api/auth/login or /logout
            list_res = subprocess.run(
                ['node', str(CLI), 'agent', 'list', '--session-file', str(session_file)],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert list_res.returncode == 0, list_res.stderr
            assert json.loads(list_res.stdout) == {'agents': []}

            logout_res = subprocess.run(
                ['node', str(CLI), 'auth', 'logout', '--session-file', str(session_file)],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert logout_res.returncode == 0, logout_res.stderr
            assert not session_file.exists()
            logout_data = json.loads(logout_res.stdout)
            assert logout_data['status'] == 'logged_out'
            assert logout_data['session_file_deleted'] is True
            assert logout_data['remote_logout_attempted'] is True

            assert [p for _, p, _ in events] == [
                '/api/auth/login',
                '/api/agents?summary=true',
                '/api/auth/logout',
            ]
        finally:
            http.shutdown()
            worker.join(5)


def test_token_file_accepts_json_payload_without_401(endpoint, tmp_path: Path) -> None:
    json_token_file = tmp_path / 'auth-blob.json'
    json_token_file.write_text(json.dumps({'access_token': 'fixture-only'}), encoding='utf-8')
    res = subprocess.run(
        ['node', str(CLI), 'llm-policy', 'list', '--runtime-url', endpoint, '--token-file', str(json_token_file)],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert res.returncode == 0, res.stderr
    assert json.loads(res.stdout)['authenticated'] is True


def test_env_inspect_aggregates_all_sections_and_tolerates_partial_error(tmp_path: Path) -> None:
    seen_paths: list[str] = []

    class InspectHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.headers.get('Authorization') == 'Bearer inspect-tok'
            seen_paths.append(self.path)
            if self.path == '/api/lacp/status':
                reply = json.dumps({'detail': 'simulated failure'}).encode()
                self.send_response(500)
            else:
                reply = json.dumps({'path': self.path}).encode()
                self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *args):
            pass

    session_file = tmp_path / 'session.json'
    session_file.write_text(json.dumps({'access_token': 'inspect-tok'}), encoding='utf-8')

    with ThreadingHTTPServer(('127.0.0.1', 0), InspectHandler) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            url = f'http://127.0.0.1:{http.server_port}'
            res = subprocess.run(
                ['node', str(CLI), 'env', 'inspect', '--runtime-url', url, '--session-file', str(session_file)],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=15,
            )
            assert res.returncode == 0, res.stderr
            payload = json.loads(res.stdout)
            sections = payload['sections']
            assert len(sections) == 14
            assert len(seen_paths) == 14
            assert sections['llm_policies'] == {'ok': True, 'data': {'path': '/api/llm-registry/execution-policies?summary=true'}}
            assert sections['lacp_status'] == {'ok': False, 'status': 500, 'error': 'simulated failure'}
            assert sections['prompts']['ok'] is True
        finally:
            http.shutdown()
            worker.join(5)


def test_auto_discovers_url_from_backend_state_file(tmp_path: Path) -> None:
    class DiscoveryHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            assert self.headers.get('Authorization') == 'Bearer discovered-tok'
            reply = json.dumps({'discovered': True}).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *args):
            pass

    runtime_dir = tmp_path / 'backend-runtime'
    runtime_dir.mkdir(parents=True)
    token_file = tmp_path / 'token.txt'
    token_file.write_text('discovered-tok\n', encoding='utf-8')

    with ThreadingHTTPServer(('127.0.0.1', 0), DiscoveryHandler) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            state_file = runtime_dir / 'backend-state.json'
            state_file.write_text(json.dumps({'baseUrl': f'http://127.0.0.1:{http.server_port}'}), encoding='utf-8')
            env = {k: v for k, v in os.environ.items() if k != 'SPREAD_AI_RUNTIME_URL'}
            env['SPREAD_AI_BACKEND_RUNTIME_DIR'] = str(runtime_dir)
            res = subprocess.run(
                ['node', str(CLI), 'system-settings', 'get', '--token-file', str(token_file)],
                cwd=BUNDLE, env=env, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert res.returncode == 0, res.stderr
            assert json.loads(res.stdout) == {'discovered': True}
        finally:
            http.shutdown()
            worker.join(5)


def test_bundled_orchestration_skills_install_cleanly_and_do_not_leak_before_install(tmp_path: Path) -> None:
    expected_bundled = {
        'task-context-recall',
        'problem-worker',
        'Scout',
        'task-orchestrator',
        'system-design-methodology',
        'backend-architecture-standard',
        'tech-architecture-standard',
        'frontend-architecture-standard',
        'frontend-tech-architecture-standard',
        'ui-design-standard',
        'verification-and-debugging',
        'chrome-cdp',
        'DevOps',
        'memory-index-maintenance',
        'git-file-knowledge-sync',
    }
    installer_script = ONBOARDING_BUNDLE / 'scripts' / 'install-bundled-skills.mjs'
    assert installer_script.is_file()

    # BuiltinSkillInstaller installs only the 2 top-level built-in skills;
    # nested resources/skills/* must NOT be discovered before Step 5 installation.
    builtin_installer = BuiltinSkillInstaller(source_root=BUNDLE.parent)
    builtin_installer.install_all(tmp_path)
    repo = FilesystemSkillRepository(lambda: str(tmp_path))
    assert {s.skill_id for s in repo.list_all()} == {
        BUILTIN_CONFIG_MANAGEMENT_SKILL_ID,
        BUILTIN_ONBOARDING_GUIDE_SKILL_ID,
    }

    # --list enumerates all 15 bundled skills.
    listed = subprocess.run(
        ['node', str(installer_script), '--list'],
        cwd=ONBOARDING_BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert listed.returncode == 0, listed.stderr
    assert set(json.loads(listed.stdout)['skills']) == expected_bundled

    # Installing from installed onboarding skill copies all 15 bundled skills into target skills_dir.
    installed_script = tmp_path / BUILTIN_ONBOARDING_GUIDE_SKILL_ID / 'scripts' / 'install-bundled-skills.mjs'
    install_res = subprocess.run(
        ['node', str(installed_script), '--target-dir', str(tmp_path)],
        cwd=tmp_path, capture_output=True, encoding='utf-8', timeout=15,
    )
    assert install_res.returncode == 0, install_res.stderr
    install_payload = json.loads(install_res.stdout)
    assert set(install_payload['installed']) == expected_bundled
    assert install_payload['skipped_existing'] == []

    # Re-running preserves existing directories without overwriting custom edits.
    custom_marker = tmp_path / 'problem-worker' / 'SKILL.md'
    original_content = custom_marker.read_text(encoding='utf-8')
    custom_marker.write_text('custom worker notes', encoding='utf-8')
    rerun_res = subprocess.run(
        ['node', str(installed_script), '--target-dir', str(tmp_path)],
        cwd=tmp_path, capture_output=True, encoding='utf-8', timeout=15,
    )
    assert rerun_res.returncode == 0, rerun_res.stderr
    rerun_payload = json.loads(rerun_res.stdout)
    assert set(rerun_payload['skipped_existing']) == expected_bundled
    assert rerun_payload['installed'] == []
    assert custom_marker.read_text(encoding='utf-8') == 'custom worker notes'
    custom_marker.write_text(original_content, encoding='utf-8')

    # After Step 5 installation + scan, all 15 bundled skills + 2 top-level built-in skills are discoverable.
    repo.scan()
    discovered_ids = {s.skill_id for s in repo.list_all()}
    assert expected_bundled | {BUILTIN_CONFIG_MANAGEMENT_SKILL_ID, BUILTIN_ONBOARDING_GUIDE_SKILL_ID} <= discovered_ids

    # Also validate blueprint Scout and problem-worker skill_ids are all satisfied.
    required_by_blueprints = expected_bundled - {'Scout', 'task-orchestrator'} | {'spread-ai-config-management'}
    assert required_by_blueprints <= discovered_ids


def test_secret_init_verify_and_clean_lifecycle_never_echoes_values(tmp_path: Path) -> None:
    secret_file = tmp_path / 'oss-secret.properties'
    init_res = subprocess.run(
        ['node', str(CLI), 'secret', 'init', '--template', 'oss', '--file', str(secret_file)],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert init_res.returncode == 0, init_res.stderr
    init_data = json.loads(init_res.stdout)
    assert init_data['status'] == 'created'
    assert init_data['template'] == 'oss'
    assert init_data['keys'] == ['access_key_id', 'access_key_secret']
    assert secret_file.is_file()

    verify_placeholder = subprocess.run(
        [
            'node', str(CLI), 'secret', 'verify',
            '--file', str(secret_file),
            '--keys', 'access_key_id,access_key_secret,extra_key',
        ],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert verify_placeholder.returncode == 0, verify_placeholder.stderr
    placeholder_data = json.loads(verify_placeholder.stdout)
    assert placeholder_data['ready'] is False
    assert placeholder_data['keys'] == {
        'access_key_id': 'placeholder',
        'access_key_secret': 'placeholder',
        'extra_key': 'missing',
    }

    env_file = tmp_path / '.env'
    env_file.write_text(
        '# comment\nexport GEMINI_EMBED_KEY_1="gemini-live-secret-val"\nEMPTY_KEY=\n',
        encoding='utf-8',
    )
    verify_filled = subprocess.run(
        ['node', str(CLI), 'secret', 'verify', '--file', str(env_file), '--keys', 'GEMINI_EMBED_KEY_1'],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert verify_filled.returncode == 0, verify_filled.stderr
    assert 'gemini-live-secret-val' not in verify_filled.stdout
    assert 'gemini-live-secret-val' not in verify_filled.stderr
    assert json.loads(verify_filled.stdout)['ready'] is True

    verify_empty = subprocess.run(
        ['node', str(CLI), 'secret', 'verify', '--file', str(env_file), '--keys', 'EMPTY_KEY'],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert verify_empty.returncode == 0, verify_empty.stderr
    assert json.loads(verify_empty.stdout) == {
        'file': str(env_file.resolve()),
        'ready': False,
        'keys': {'EMPTY_KEY': 'empty'},
    }

    clean_res = subprocess.run(
        ['node', str(CLI), 'secret', 'clean', '--file', str(secret_file)],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert clean_res.returncode == 0, clean_res.stderr
    assert json.loads(clean_res.stdout)['deleted'] is True
    assert not secret_file.exists()

    clean_again = subprocess.run(
        ['node', str(CLI), 'secret', 'clean', '--file', str(secret_file)],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert clean_again.returncode == 0, clean_again.stderr
    assert json.loads(clean_again.stdout)['deleted'] is False


def test_auth_login_rejects_unreplaced_placeholder(endpoint, tmp_path: Path) -> None:
    login_file = tmp_path / 'login-placeholder.properties'
    init_res = subprocess.run(
        ['node', str(CLI), 'secret', 'init', '--template', 'login', '--file', str(login_file)],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert init_res.returncode == 0, init_res.stderr

    login_res = subprocess.run(
        [
            'node', str(CLI), 'auth', 'login',
            '--runtime-url', endpoint,
            '--login-file', str(login_file),
            '--delete-login-file',
        ],
        cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
    )
    assert login_res.returncode != 0
    err = json.loads(login_res.stderr)
    assert err['code'] == 'placeholder_not_replaced'
    assert login_file.exists()


def test_secrets_file_injection_validation_redaction_and_cleanup(tmp_path: Path) -> None:
    received: list[dict] = []
    fail_mode = {'fail': True}

    class SecretHandler(BaseHTTPRequestHandler):
        def do_PUT(self):
            length = int(self.headers.get('Content-Length', 0))
            body = json.loads(self.rfile.read(length))
            received.append(body)
            if fail_mode['fail']:
                msg = f"rejected ak={body.get('object_storage_access_key_id')}"
                reply = json.dumps({'detail': msg}).encode()
                self.send_response(400)
            else:
                reply = json.dumps({'ok': True}).encode()
                self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

        def log_message(self, *args):
            pass

    token_file = tmp_path / 'session.txt'
    token_file.write_text('fixture-tok', encoding='utf-8')
    secrets_file = tmp_path / 'oss-secret.properties'
    payload_file = tmp_path / 'oss-payload.json'
    payload_file.write_text(
        json.dumps({
            'gateway_provider': 'aliyun_oss',
            'object_storage_access_key_id': '{{secret:access_key_id}}',
            'object_storage_access_key_secret': '{{secret:access_key_secret}}',
        }),
        encoding='utf-8',
    )

    subprocess.run(
        ['node', str(CLI), 'secret', 'init', '--template', 'oss', '--file', str(secrets_file)],
        cwd=BUNDLE, check=True, capture_output=True, encoding='utf-8', timeout=10,
    )

    with ThreadingHTTPServer(('127.0.0.1', 0), SecretHandler) as http:
        worker = Thread(target=http.serve_forever, daemon=True)
        worker.start()
        try:
            url = f'http://127.0.0.1:{http.server_port}'

            # 1. Missing --secrets-file is rejected before network call
            no_sec = subprocess.run(
                ['node', str(CLI), 'object-storage', 'update', '--runtime-url', url, '--session-file', str(token_file), '--file', str(payload_file)],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert no_sec.returncode != 0
            assert '--secrets-file' in json.loads(no_sec.stderr)['error']
            assert len(received) == 0

            # 2. Unreplaced placeholder in secrets file is rejected before network call
            unreplaced = subprocess.run(
                [
                    'node', str(CLI), 'object-storage', 'update',
                    '--runtime-url', url, '--session-file', str(token_file),
                    '--file', str(payload_file), '--secrets-file', str(secrets_file),
                    '--delete-secrets-file', '--delete-file',
                ],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert unreplaced.returncode != 0
            assert json.loads(unreplaced.stderr)['code'] == 'placeholder_not_replaced'
            assert secrets_file.exists() and payload_file.exists()
            assert len(received) == 0

            # 3. Filled secrets + upstream HTTP error: secret is redacted from stderr and files are preserved
            secrets_file.write_text(
                'access_key_id=LTAI5tSecretId123\naccess_key_secret=SuperSecretKey456\n',
                encoding='utf-8',
            )
            err_run = subprocess.run(
                [
                    'node', str(CLI), 'object-storage', 'update',
                    '--runtime-url', url, '--session-file', str(token_file),
                    '--file', str(payload_file), '--secrets-file', str(secrets_file),
                    '--delete-secrets-file', '--delete-file',
                ],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert err_run.returncode != 0
            assert 'LTAI5tSecretId123' not in err_run.stderr
            assert 'SuperSecretKey456' not in err_run.stderr
            assert '***' in json.loads(err_run.stderr)['error']
            assert secrets_file.exists() and payload_file.exists()

            # 4. Success: injected values arrive at runtime and both files are deleted
            fail_mode['fail'] = False
            ok_run = subprocess.run(
                [
                    'node', str(CLI), 'object-storage', 'update',
                    '--runtime-url', url, '--session-file', str(token_file),
                    '--file', str(payload_file), '--secrets-file', str(secrets_file),
                    '--delete-secrets-file', '--delete-file',
                ],
                cwd=BUNDLE, capture_output=True, encoding='utf-8', timeout=10,
            )
            assert ok_run.returncode == 0, ok_run.stderr
            assert received[-1]['object_storage_access_key_id'] == 'LTAI5tSecretId123'
            assert received[-1]['object_storage_access_key_secret'] == 'SuperSecretKey456'
            assert not secrets_file.exists()
            assert not payload_file.exists()
        finally:
            http.shutdown()
            worker.join(5)
