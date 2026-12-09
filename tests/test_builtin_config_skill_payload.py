"""Exercise the shipped Skill, not a copy in a developer's installation."""
from __future__ import annotations

import json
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
