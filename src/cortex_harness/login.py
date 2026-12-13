"""IM-neutral headless login via the installed CLIs, without a model call.

See docs/cortex/standalone-help-login-20261116.md for limits and lifecycle.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import html
import json
import os
from pathlib import Path
import re
import shutil
import signal
import tempfile
import time
from uuid import uuid4

from cortex.paths import (resolve_agy_cli_dir, resolve_agy_executable,
                          resolve_codex_executable, resolve_codex_home,
                          resolve_deepseek_api_key_file, resolve_state_dir)
from .common import load_env_value

ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')
URL = re.compile(r'https://(?:accounts\.google\.com|auth\.openai\.com)/[^\s\x1b]+')
DEVICE_CODE = re.compile(r'\b[A-Z0-9]{4}-[A-Z0-9]{4,8}\b')


def can_manage_login(cfg, actor):
    owners = {str(cfg.get('owner_user_id') or '')} | {str(x) for x in cfg.get('owner_user_ids', ())}
    return bool(actor and str(actor) in owners)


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
        data = json.loads(path.read_text())
        if not isinstance(data, dict):
            return False
        if provider == 'agy':
            return bool(data.get('token'))
        tokens = data.get('tokens') or {}
        return bool(data.get('OPENAI_API_KEY') or isinstance(tokens, dict) and tokens.get('access_token'))
    except (OSError, ValueError):
        return False


def _install(source, target):
    target.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix='.login-', dir=target.parent)
    try:
        with os.fdopen(fd, 'wb') as out:
            out.write(source.read_bytes())
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)


async def stop_process(proc):
    if proc.returncode is None:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            # Termination grace only, not a login/network deadline.
            await asyncio.wait_for(proc.wait(), 2)
        except TimeoutError:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await proc.wait()


@dataclass
class Pending:
    provider: str
    target: Path
    stage: Path
    source: Path
    proc: asyncio.subprocess.Process
    actor: str
    conversation: str
    url: str
    code: str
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
        path = credential_path(cfg, 'codex')
        env = {**os.environ, 'CODEX_HOME': str(path.parent)}
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(resolve_codex_executable(cfg), 'login', 'status',
                env=env, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT, start_new_session=True)
            await asyncio.wait_for(proc.communicate(), self.status_seconds)
            codex = '已有登录凭据' if proc.returncode == 0 else '未登录'
        except (OSError, TimeoutError):
            codex = '登录状态检查失败（可重试）'
        finally:
            if proc:
                await stop_process(proc)
        agy = '已有 OAuth 凭据' if _valid_credential(credential_path(cfg, 'agy'), 'agy') else '未登录'
        has_dsh = bool(os.environ.get('DEEPSEEK_API_KEY') or load_env_value(resolve_deepseek_api_key_file(cfg), 'DEEPSEEK_API_KEY'))
        dsh = '已配置 API Key（可直接对话）' if has_dsh else '未配置 API Key'
        return (f'服务器模型后端状态：\n- DSH (DeepSeek)：{dsh}\n- Codex：{codex}\n- AGY：{agy}\n'
                '凭据状态不代表额度或模型调用已验证。\n\n'
                '`!login codex`：设备码登录；`!login agy`：Google 授权；'
                '`!login agy <授权码或回调URL>`：回填；`!login cancel`：取消本线程等待。\n'
                '登录更新服务器共享账号，不是个人 Slack 账号。')

    def instructions(self, p):
        minutes = max(1, round((p.expires - time.time()) / 60))
        if p.provider == 'codex':
            return (f'Codex 设备码登录：\n1. 浏览器打开 {p.url}\n2. 输入 `{p.code}` 并确认账号。\n'
                    '如页面要求，先在 ChatGPT 安全设置中开启设备码登录。\n'
                    f'本地等待约 {minutes} 分钟，完成后自动回执。')
        return (f'AGY Google 登录：\n1. 浏览器打开 <{p.url}|Google 授权页面> 并确认账号。\n'
                '2. 在本线程回复 `!login agy <授权码或完整回调URL>`。\n'
                f'本地等待约 {minutes} 分钟，失败或取消不改旧凭据。')

    async def start(self, cfg, provider, actor, conversation, notify):
        target = credential_path(cfg, provider).resolve()
        if target in self.pending:
            p = self.pending[target]
            if (p.actor, p.conversation) == (actor, conversation):
                return self.instructions(p)
            return '此后端已有待完成的登录，请在原发起线程完成或取消后再试。'
        parent = resolve_state_dir(cfg) / 'login-staging'
        parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        stage = Path(tempfile.mkdtemp(prefix=provider+'-', dir=parent))
        env = {**os.environ, **(cfg.get('environment') or {})}
        if provider == 'codex':
            env['CODEX_HOME'] = str(stage)
            source = stage / 'auth.json'
            args = [resolve_codex_executable(cfg), '-c', 'cli_auth_credentials_store="file"', 'login', '--device-auth']
        else:
            env['HOME'] = str(stage)
            env.pop('CORTEX_AGY_CLI_DIR', None)
            source = stage / '.gemini/antigravity-cli/antigravity-oauth-token'
            args = [resolve_agy_executable(cfg), 'acp', '--login']
        proc = None
        try:
            proc = await asyncio.create_subprocess_exec(*args, env=env, cwd=stage,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT, start_new_session=True)
            from cortex.runtime.control import process_birth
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
            p = Pending(provider, target, stage, source, proc, actor, conversation,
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
                _install(p.source, p.target)
                result = (f'{p.provider} 登录成功，服务器共享凭据已更新。可用 `!m list` 查看模型并新建线程开始对话；'
                          '正在执行的任务未重启，已驻留的后端可能仍使用旧账号。')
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

    async def handle(self, session_cfg, body, *, actor, conversation, notify=None):
        cfg = self.config(session_cfg)
        if not can_manage_login(cfg, actor):
            return '只有已配置的管理员可以查看或更新服务器模型登录；请联系本实例管理员。'
        words = body.strip().split(None, 1)
        sub = words[0].lower() if words else 'status'
        rest = words[1] if len(words) > 1 else ''
        async with self.lock:
            if sub == 'status' and not rest:
                return await self.status(cfg)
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
            if sub in ('codex', 'agy') and not rest:
                return await self.start(cfg, sub, actor, conversation, notify)
            if sub == 'agy' and rest:
                p = self.pending.get(credential_path(cfg, 'agy').resolve())
                if not p or (p.actor, p.conversation) != (actor, conversation):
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
        from cortex.runtime.control import process_birth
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
