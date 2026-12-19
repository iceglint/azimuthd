"""IM-neutral headless login via the installed CLIs, without a model call.

See docs/quickstart.md for limits and lifecycle.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import html
import json
import os
from azimuthd.tools.process.environment import discard_env
from pathlib import Path
import re
import shutil
import signal
import tempfile
import subprocess
import sys
import time
from uuid import uuid4

from azimuthd.core.edge.ports.paths import resolve_agy_cli_dir, resolve_codex_executable, resolve_codex_home, resolve_deepseek_api_key_file, resolve_state_dir
from azimuthd.harnesses.common.common import load_env_value
from azimuthd.harnesses.common.auth_accounts import Accounts, CredentialError, KEYS, NATIVE, check_id, private_dir, validate_native

ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')
URL = re.compile(r'https://(?:accounts\.google\.com|auth\.openai\.com)/[^\s\x1b]+')
DEVICE_CODE = re.compile(r'\b[A-Z0-9]{4}-[A-Z0-9]{4,8}\b')


def oauth_input(raw):
    value = html.unescape(raw.strip()).strip('`')
    if value.startswith('<') and value.endswith('>'):
        value = value[1:-1].split('|', 1)[0]
    if not value or any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError('请粘贴单行授权码或完整回调 URL。')
    return value


def credential_path(cfg, provider):
    return (resolve_codex_home(cfg) / 'auth.json' if provider == 'codex'
            else resolve_agy_cli_dir(cfg) / 'antigravity-oauth-token')


def _valid_credential(path, provider):
    try:
        validate_native(path.read_bytes(), provider)
        return True
    except (OSError, CredentialError):
        return False


def login_stage(cfg, provider):
    state = resolve_state_dir(cfg)
    state.mkdir(parents=True, mode=0o700, exist_ok=True)
    parent = private_dir(state / 'login-staging', create=True)
    return Path(tempfile.mkdtemp(prefix=provider + '-', dir=parent))


def login_plan(cfg, provider, stage):
    from azimuthd.harnesses.common.credentials_cli import executable
    env = {**os.environ, **(cfg.get('environment') or {})}
    for name in set().union(*KEYS.values()):
        env.pop(name, None)
    discard_env(env, 'AZIMUTH_AGY_CLI_DIR')
    env.pop('DBUS_SESSION_BUS_ADDRESS', None)
    env.update(HOME=str(stage), CODEX_HOME=str(stage), CLAUDE_CONFIG_DIR=str(stage / '.claude'))
    for kind in ('DATA', 'CONFIG', 'STATE', 'CACHE'):
        env['XDG_' + kind + '_HOME'] = str(stage / kind.lower())
    commands = {
        'codex': ['-c', 'cli_auth_credentials_store="file"', 'login', '--device-auth'],
        'agy': ['acp', '--login'],
        'claude': ['auth', 'login'],
        'opencode': ['--standalone', 'auth', 'login'],
    }
    return [executable(cfg, provider), *commands[provider]], env, stage / NATIVE[provider]


def install_login(cfg, provider, account, source):
    try:
        Accounts(cfg).store(account, provider, native=source.read_bytes())
    except OSError:
        raise CredentialError('native login did not produce a readable credential file') from None


def terminal_login(cfg, provider, account):
    check_id(account)
    if not sys.stdin.isatty():
        raise ValueError('native login needs a terminal; use auth import for unattended setup')
    stage = login_stage(cfg, provider)
    try:
        command, env, source = login_plan(cfg, provider, stage)
        if subprocess.call(command, env=env, cwd=stage):
            raise CredentialError('native login did not complete; existing credentials are unchanged')
        install_login(cfg, provider, account, source)
    finally:
        shutil.rmtree(stage, ignore_errors=True)


from azimuthd.tools.process.process import stop_process


@dataclass
class Pending:
    provider: str
    cfg: dict = field(repr=False)
    account: str
    target: Path
    stage: Path
    source: Path
    proc: asyncio.subprocess.Process
    actor: str
    conversation: str
    url: str = field(repr=False)
    code: str = field(repr=False)
    expires: float
    notify: object
    run_id: str
    task: asyncio.Task | None = None
    submitted: bool = False


class LoginManager:
    def __init__(self, cfg=None):
        self.cfg = cfg or {}
        settings = self.cfg.get('login') or {}
        self.wait_seconds = float(settings.get('wait_seconds', 900))
        self.start_seconds = float(settings.get('start_seconds', 30))
        self.status_seconds = float(settings.get('status_seconds', 10))
        self.pending = {}
        self.lock = asyncio.Lock()

    def config(self, session_cfg):
        return {**self.cfg, **session_cfg}

    async def status(self, cfg):
        from azimuthd.harnesses.common.credentials_cli import status
        try:
            report = status(cfg, self.routes(cfg))
        except (OSError, ValueError):
            return '受管账号状态检查失败；请用 azimuthctl auth status 检查本机配置。'
        lines = ['服务器受管模型账号（未联网验活）：']
        for row in report['accounts']:
            state = '本地凭据就绪' if row['ready'] else '本地凭据缺失或不可用'
            routes = '、'.join(row['routes'])
            lines.append(f"- {row['harness']} · `{row['id']}`：{state}" + (f'；已绑定 {routes}' if routes else '；未绑定'))
        if not report['accounts']:
            lines.append('暂无受管账号。已有本机登录可用 azimuthctl auth discover 导入。')
        lines.append('Codex／AGY 可在这里启动登录；Claude／OpenCode 可用本机登录或导入；DSH 使用 API Key。')
        return '\n'.join(lines)

    @staticmethod
    def routes(cfg):
        return Path(cfg.get('routes_file') or cfg.get('routes_path') or resolve_state_dir(cfg) / 'routes.json')

    def instructions(self, p):
        minutes = max(1, round((p.expires - time.time()) / 60))
        if p.provider == 'codex':
            return (f'Codex 设备码登录：\n1. 浏览器打开 {p.url}\n2. 输入 `{p.code}` 并确认账号。\n'
                    '如页面要求，先在 ChatGPT 安全设置中开启设备码登录。\n'
                    f'本地等待约 {minutes} 分钟，完成后自动回执。')
        return (f'AGY Google 登录：\n1. 浏览器打开 <{p.url}|Google 授权页面> 并确认账号。\n'
                '2. 在本线程回复 `!login agy <授权码或完整回调URL>`。\n'
                f'本地等待约 {minutes} 分钟，失败或取消不改旧凭据。')

    async def start(self, cfg, provider, actor, conversation, notify, *, account=None):
        account = check_id(account or provider)
        target = Accounts(cfg).credentials / account
        if target in self.pending:
            p = self.pending[target]
            if (p.actor, p.conversation) == (actor, conversation):
                return self.instructions(p)
            return '此后端已有待完成的登录，请在原发起线程完成或取消后再试。'
        stage = login_stage(cfg, provider)
        args, env, source = login_plan(cfg, provider, stage)
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(*args, env=env, cwd=stage,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT, start_new_session=True)
            from azimuthd.core.edge.ports.control import process_birth
            (stage / 'owner.json').write_text(json.dumps({'pid': proc.pid, 'birth': process_birth(proc.pid)}))
            text = ''
            async with asyncio.timeout(self.start_seconds):
                while True:
                    chunk = await proc.stdout.read(4096)
                    if not chunk:
                        raise RuntimeError('CLI 在返回授权链接前退出')
                    text += ANSI.sub('', chunk.decode('utf-8', 'replace'))
                    urls = URL.findall(text)
                    codes = DEVICE_CODE.findall(text)
                    if urls and (provider == 'agy' or codes):
                        break
            p = Pending(provider, cfg, account, target, stage, source, proc, actor, conversation,
                urls[0], codes[0] if provider == 'codex' else '', time.time()+self.wait_seconds,
                notify, uuid4().hex)
            self.pending[target] = p
            p.task = asyncio.create_task(self.watch(p), name='login-'+p.run_id)
            return self.instructions(p)
        except (OSError, TimeoutError, RuntimeError) as exc:
            if proc:
                await stop_process(proc)
            shutil.rmtree(stage)
            return f'{provider} 登录启动失败（{type(exc).__name__}）；请检查 CLI 和代理后重试，旧凭据未改动。'
        except BaseException:
            if proc:
                await stop_process(proc)
            shutil.rmtree(stage)
            raise

    async def watch(self, p):
        result = ''
        try:
            async with asyncio.timeout(self.wait_seconds):
                # Drain without retaining terminal logs or OAuth material.
                while await p.proc.stdout.read(4096):
                    pass
                rc = await p.proc.wait()
            if rc != 0 or not _valid_credential(p.source, p.provider):
                result = f'{p.provider} 登录失败（CLI 退出码 {rc}），旧凭据未改动。请重新执行 `!login {p.provider}`。'
            else:
                await asyncio.to_thread(install_login, p.cfg, p.provider, p.account, p.source)
                result = (f'{p.provider} 登录成功，已保存账号 `{p.account}`。可在路由绑定该账号；'
                          '正在执行的任务不受影响。')
        except TimeoutError:
            result = f'{p.provider} 本地登录等待到期，旧凭据未改动；可重新执行 `!login {p.provider}`。'
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            result = f'{p.provider} 登录凭据安装失败（{type(exc).__name__}），请重试。'
        finally:
            await stop_process(p.proc)
            shutil.rmtree(p.stage, ignore_errors=True)
            if self.pending.get(p.target) is p:
                self.pending.pop(p.target)
        if result and p.notify:
            await p.notify(p.run_id, result)

    async def handle(self, session_cfg, body, *, actor, conversation, grant=None, notify=None, target=None):
        cfg = self.config(session_cfg)
        if not grant or not grant.allows('control.login'):
            return '只有已配置的管理员可以查看或更新服务器模型登录；请联系本实例管理员。'
        words = body.strip().split(None, 1)
        sub = words[0].lower() if words else 'status'
        rest = words[1] if len(words) > 1 else ''
        async with self.lock:
            if sub == 'status' and not rest:
                return await self.status(cfg)
            if sub == 'bind':
                if target is None or not rest:
                    return '在要绑定的私域会话回复 `!login bind 账号名`，或用 azimuthctl auth bind 设置其他范围。'
                from azimuthd.harnesses.common.credentials_cli import bind_accounts
                try:
                    await asyncio.to_thread(bind_accounts, cfg, self.routes(cfg), [check_id(rest)],
                                            target_label=f'{target.platform}:{target.channel}')
                except (OSError, ValueError) as exc:
                    return '未修改绑定：' + (str(exc) if isinstance(exc, CredentialError)
                                                else '请检查当前路由和账号是否已配置。')
                return f'已将 `{rest}` 绑定到当前私域；下一次新请求使用该账号。'
            if sub == 'cancel' and not rest:
                pending = [p for p in self.pending.values() if (p.actor, p.conversation) == (actor, conversation)]
                await self.cancel(pending)
                return '已取消本线程待完成的登录，旧凭据保留。' if pending else '本线程没有待完成的登录。'
            if sub in ('dsh', 'deepseek') and not rest:
                has_dsh = bool(os.environ.get('DEEPSEEK_API_KEY') or load_env_value(resolve_deepseek_api_key_file(cfg), 'DEEPSEEK_API_KEY'))
                if has_dsh:
                    return ('DSH (DeepSeek) 已在服务器配置共享 API Key，无需浏览器 OAuth 登录，可直接新建线程对话'
                            '（可用 `!m` 查看当前默认模型，或 `!m dsh` / `!m v4-pro` 切换）。\n'
                            '如需接入 OpenAI / Google 账号，请使用 `!login codex` 或 `!login agy`。')
                return 'DSH (DeepSeek) 使用服务器环境文件 `deepseek.env`（`DEEPSEEK_API_KEY`）配置，暂未检测到密钥；OpenAI / Google 登录请用 `!login codex` 或 `!login agy`。'
            if sub in ('claude', 'opencode') and (not rest or len(rest.split()) == 1):
                if rest:
                    try:
                        check_id(rest)
                    except CredentialError:
                        return '账号 ID 无效。'
                return (f'此 CLI 需要本机交互或浏览器回调。请在终端执行 '
                        f'`azimuthctl auth login {sub} --account {rest or sub}`，或用 `auth import` 导入。')
            pending_agy = [p for p in self.pending.values()
                           if p.provider == 'agy' and (p.actor, p.conversation) == (actor, conversation)]
            callback = sub == 'agy' and rest and (not rest.isascii() or not rest.replace('-', '').replace('_', '').isalnum()
                                                   or bool(self.pending) and rest not in {p.account for p in pending_agy})
            if sub in ('codex', 'agy') and not callback:
                try:
                    return await self.start(cfg, sub, actor, conversation, notify, account=rest or None)
                except CredentialError:
                    return '账号 ID 无效，或受管目录无法安全使用。'
            if callback:
                p = pending_agy[0] if len(pending_agy) == 1 else None
                if not p:
                    return '请由原发起人在原线程提交授权码；若没有登录等待，先发送 `!login agy`。'
                if p.submitted:
                    return '授权码已提交，正在等待原生 CLI 完成；结果会自动回执。'
                try:
                    code = oauth_input(rest)
                    p.proc.stdin.write((code+'\n').encode())
                    await p.proc.stdin.drain()
                    p.submitted = True
                except ValueError as exc:
                    return str(exc)
                except (BrokenPipeError, ConnectionResetError):
                    return '原生登录进程已退出，请重新发送 `!login agy`。'
                return '已提交授权码，正在由 AGY 校验；成功或失败会自动回执。'
            return '用法：`!login [status|codex|agy|cancel]`；回填用 `!login agy <授权码或回调URL>`。'

    async def cancel(self, pending):
        tasks = [p.task for p in pending]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # A task cancelled before its coroutine first runs has no finally block.
        for p in pending:
            await stop_process(p.proc)
            shutil.rmtree(p.stage, ignore_errors=True)
            self.pending.pop(p.target, None)

    async def close(self):
        await self.cancel(list(self.pending.values()))

    def clean_orphans(self):
        from azimuthd.core.edge.ports.control import process_birth
        parent = resolve_state_dir(self.cfg) / 'login-staging'
        if not parent.exists():
            return
        for stage in parent.iterdir():
            marker = stage / 'owner.json'
            if not marker.is_file():
                continue
            try:
                owner = json.loads(marker.read_text())
            except (OSError, ValueError):
                continue
            if owner.get('birth') and process_birth(owner['pid']) != owner['birth']:
                shutil.rmtree(stage)
