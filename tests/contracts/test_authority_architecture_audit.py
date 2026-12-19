"""Regression cases for the grant-only source architecture gate."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from textwrap import dedent

import pytest


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts/authority_audit.py'
SPEC = importlib.util.spec_from_file_location('az_authority_audit', SCRIPT)
audit = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = audit
SPEC.loader.exec_module(audit)


@pytest.mark.parametrize(('code', 'path', 'source'), [
    ('AG001', 'src/azimuthd/harnesses/dsh/dsh.py', """
        if cfg.get('public') and sandbox != 'danger-full-access':
            return denied()
    """),
    ('AG001', 'src/azimuthd/core/runtime/turns/turn_pipeline.py', """
        bit = 'semi_' + 'public'
        session.config[bit] = True
    """),
    ('AG001', 'src/azimuthd/core/policy/routes/route_view.py', """
        for key in ('public', 'semi_public'):
            if cfg.get(key):
                admit()
    """),
    ('AG001', 'src/azimuthd/core/runtime/turns/turn_pipeline.py', """
        session.config.update(semi_public=True)
    """),
    ('AG001', 'src/azimuthd/core/capabilities/media/voice/worker.py', """
        scope = configured_field_access(route)
        if scope != 'private':
            cfg[scope] = True
    """),
    ('AG001', 'src/azimuthd/core/capabilities/media/voice/worker.py', """
        for scope in AUDIENCES:
            cfg.setdefault(scope, True)
    """),
    ('AG002', 'src/azimuthd/core/edge/http/_task_api/authority.py', """
        if access.owner and access.direct and access.tier == 'semi_public':
            return True
    """),
    ('AG002', 'src/azimuthd/core/edge/http/handler.py', """
        if context.get('c2c_provenance') == 'owner':
            return True
    """),
    ('AG002', 'src/azimuthd/core/authority/identity/actors.py', """
        db.execute("SELECT item FROM inbox WHERE json_extract(source_context,'$.armed_principal')='owner'")
    """),
    ('AG003', 'src/azimuthd/core/authority/identity/service_auth.py', """
        SERVICE_NAME = 'example-producer'
        def authorize(context):
            caller = context.get('caller_service')
            return caller != SERVICE_NAME
    """),
    ('AG003', 'extensions/sample/src/sample/integration_http.py', """
        from registration import REPAIR_SERVICE as REPAIR
        def integration_owner(authority):
            caller = authority.removeprefix('service:') if authority.startswith('service:') else None
            if caller not in {REPAIR, integration_service()}:
                raise PermissionError
    """),
    ('AG003', 'src/azimuthd/core/edge/http/handler.py', """
        match request.caller_service:
            case 'example-producer' | 'legacy-producer':
                return True
    """),
    ('AG003', 'src/azimuthd/core/edge/http/handler.py', """
        from azimuthd.core.authority.identity.service_auth import operation_allowed as legacy
        return legacy(spec, method_and_path)
    """),
    ('AG004', 'extensions/sample/src/sample/host_plugins/registry.py', """
        TIERS = {'public': 0, 'semi_public': 1, 'private': 1}
    """),
    ('AG004', 'src/azimuthd/core/capabilities/plugins/registry.py', """
        policy = read(root / 'plugin-policy.json')
    """),
    ('AG005', 'src/azimuthd/surfaces/qq/product/native_forward.py', """
        ACTORS = frozenset(setting('CORTEX_QQ_FORWARD_ACTORS', ()))
    """),
    ('AG005', 'src/azimuthd/harnesses/common/common.py', """
        env['CORTEX_TASK_TOKEN'] = token
    """),
    ('AG005', 'src/azimuthd/core/edge/http/handler.py', """
        async def endpoint(x_cortex_task: str = Header(None)):
            return lease(x_cortex_task)
    """),
    ('AG005', 'src/azimuthd/core/edge/http/handler.py', """
        headers['X-Cortex-Service'] = credential
    """),
    ('AG005', 'src/azimuthd/core/edge/http/handler.py', """
        async def endpoint(x_cortex_service: str = Header(None)):
            return x_cortex_service
    """),
    ('AG006', 'src/azimuthd/core/authority/grants/assets.py', """
        check(any('external' in grant['subjects'] and address == key(target) for grant in rules))
    """),
])
def test_detects_retired_shapes(code, path, source):
    assert code in {finding.code for finding in audit.check_source(path, dedent(source))}


def test_grant_consumption_audience_projection_and_service_metadata_are_not_acls():
    source = """
        for name in ('AZIMUTH_PUBLIC_SESSION', 'AZIMUTH_SEMI_PUBLIC_SESSION'):
            discard_env(environment, name)
        environ.pop('CORTEX_TASK_TOKEN', None)
        cfg.pop('public', None)
        check = "CHECK (role IS NULL OR trust_lineage IN ('owner'))"

        class Audience(str, Enum):
            PUBLIC = 'public'
            SEMI_PUBLIC = 'semi_public'
        def compile(request, audience, grant, registration, actor, fields):
            public = audience == Audience.PUBLIC
            public_bins['public'] = fields
            if actor == registration.expected_actor:
                log.info('caller_service', extra={'caller_service': request.caller_service})
            if request.caller_service == registration.name and not registration.enabled:
                raise PermissionError
            route = {'access': 'public', 'exposure': {'asset_scopes': ['memes']}}
            method = route_handler.operations['catalog']
            return public, route, method, grant.allows('assets.issue', target_field)
    """
    assert audit.check_source('src/azimuthd/core/edge/http/handler.py', dedent(source)) == []


def test_legacy_read_is_confined_to_the_exact_migration_function():
    path = 'src/azimuthd/tools/process/route_metadata.py'
    source = "def migrate_route_access(entry):\n    legacy_public = entry.pop('public', False)\n"
    assert audit.check_source(path, source) == []
    assert audit.check_source('src/azimuthd/core/policy/routes/route_view.py', source)[0].code == 'AG001'
    assert audit.check_source('src/azimuthd/harnesses/other.py', source)[0].code == 'AG001'
    assert audit.check_source(path, source.replace('migrate_route_access', 'configured_field_access'))[0].code == 'AG001'


def test_alias_analysis_does_not_recurse_into_self_references():
    source = """
        identity = identity if active else ''
        field = field + 'suffix'
        if identity != requested.caller_service or cfg.get(field):
            return True
    """
    assert audit.check_source('src/azimuthd/probe.py', dedent(source)) == []


def test_cli_audits_untracked_core_and_extension_and_python_entrypoints(tmp_path):
    cases = {
        'src/azimuthd/handler.py': "decision = cfg.get('public')",
        'extensions/sample/src/sample/handler.py': "decision = request.caller_service == 'custom-service'",
        'bin/run': "#!/usr/bin/env python3\nenv.get('CORTEX_PLUGIN_WORKSPACE')",
        'extensions/sample/tests/test_fixture.py': "ignored = cfg.get('public')",
    }
    for filename, data in cases.items():
        path = tmp_path / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(data, encoding='utf-8')
    result = subprocess.run([sys.executable, str(SCRIPT), '--root', str(tmp_path), '--json'],
                            cwd=tmp_path, capture_output=True, text=True, check=False)
    assert result.returncode == 1, result.stderr
    report = json.loads(result.stdout)
    assert report['files'] == 3
    assert [(f['path'], f['code']) for f in report['findings']] == [
        ('bin/run', 'AG005'), ('extensions/sample/src/sample/handler.py', 'AG003'),
        ('src/azimuthd/handler.py', 'AG001'),
    ]


def test_cli_accepts_public_shaped_tree_without_git_or_site_extension(tmp_path):
    path = tmp_path / 'src/azimuthd/disclosure.py'
    path.parent.mkdir(parents=True)
    path.write_text("summary = grant.audience == Audience.SEMI_PUBLIC\n", encoding='utf-8')
    result = subprocess.run([sys.executable, str(SCRIPT), '--root', str(tmp_path)],
                            capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stdout + result.stderr
    assert '1 production Python files, 0 findings' in result.stdout


def test_cli_reports_syntax_failure_at_source():
    [finding] = audit.check_source('src/azimuthd/handler.py', 'def broken():\n  x = (\n')
    assert (finding.code, finding.line) == ('AG000', 2)
