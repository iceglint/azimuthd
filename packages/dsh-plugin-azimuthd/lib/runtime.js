import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { access, readFile, realpath, stat } from 'node:fs/promises'
import { constants, existsSync } from 'node:fs'
import { delimiter, dirname, join, resolve } from 'node:path'
import { homedir } from 'node:os'
const exec = promisify(execFile)
export const azimuthEnv = (key) => process.env['AZIMUTH_' + key] ??
  (key === 'TASK_TOKEN' ? undefined : process.env['CORTEX_' + key])
export const hostToolsAvailable = () => (process.env.AZIMUTH_HOST_OPS ?? '1') === '1'

// Retry only a route miss from a pre-0.8 server, never scope denial,
// network ambiguity or an application-generated 404.
export async function fetchTask(url, path, options) {
  const response = await fetch(url + path, options)
  if (path.startsWith('/v1/') && response.status === 404 &&
      (await response.clone().json().catch(() => null))?.detail === 'Not Found') {
    return fetch(url + '/cortex' + path, options)
  }
  return response
}
export const defaultDir = () =>
  azimuthEnv('DATA_DIR') ||
  azimuthEnv('STATE_DIR') ||
  join(process.env.XDG_CONFIG_HOME || join(homedir(), '.config'), 'cortex')
export async function executable(name) {
  if (!name) return null
  for (const p of name.includes('/')
    ? [name]
    : (process.env.PATH ?? '')
        .split(delimiter)
        .filter(Boolean)
        .map((dir) => join(dir, name))) {
    try {
      await access(p, constants.X_OK)
      if ((await stat(p)).isFile()) return resolve(p)
    } catch {}
  }
  return null
}
export async function azimuthExecutable() {
  return (await executable('azimuthctl')) ?? (await executable('cortexctl'))
}
export async function dshExecutable() {
  const entry =
    process.argv[1] && (await realpath(process.argv[1]).catch(() => ''))
  if (entry?.endsWith('/@deepseek-ai/dsh/lib/bin.js')) {
    const launcher = await executable(
      resolve(dirname(entry), '../../../../bin/dsh'),
    )
    if (launcher) return launcher
    // npm shim: runs through its shebang, not the Node executable.
    if (await executable(entry)) return entry
  }
  return executable('dsh')
}
export async function run(file, args, signal, env = process.env) {
  signal?.throwIfAborted()
  if (!file) return { ok: false, error: 'not installed' }
  try {
    const { stdout } = await exec(file, args, { signal, env })
    return { ok: true, stdout: stdout.trim() }
  } catch (e) {
    signal?.throwIfAborted()
    // Do not reflect stderr or command lines (may contain event data or credentials).
    return {
      ok: false,
      error: e.code === 'ENOENT' ? 'not installed' : 'command failed',
      code: e.code ?? null,
      stdout: (e.stdout ?? '').trim(),
    }
  }
}
export function parsed(r) {
  try {
    return JSON.parse(r.stdout)
  } catch {
    return null
  }
}
export const configPath = () =>
  azimuthEnv('CONFIG') ||
  (!azimuthEnv('DATA_DIR') &&
  !azimuthEnv('STATE_DIR') &&
  existsSync('/srv/cortex/config.json')
    ? '/srv/cortex/config.json'
    : join(defaultDir(), 'config.json'))
export async function readConfig() {
  try {
    return JSON.parse(await readFile(configPath(), 'utf8'))
  } catch {
    return null
  }
}
export function origin(value) {
  const url = new URL(value)
  if (
    !['http:', 'https:'].includes(url.protocol) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash ||
    url.pathname !== '/'
  )
    throw Error('apiUrl must be an HTTP(S) origin')
  return url.origin
}
export function base(config) {
  return origin(
    process.env.AZIMUTH_TASK_API_URL ?? config.apiUrl ?? azimuthEnv('API_URL') ?? 'http://127.0.0.1:18184',
  )
}
export async function request(
  url,
  path,
  { signal, method = 'GET', body, headers = {} } = {},
) {
  try {
    const response = await fetchTask(url, path, {
      method,
      redirect: 'error',
      signal: AbortSignal.any([
        ...(signal ? [signal] : []),
        AbortSignal.timeout(5000),
      ]),
      headers: {
        ...headers,
        ...(body ? { 'Content-Type': 'application/json' } : {}),
      },
      body: body ? JSON.stringify(body) : undefined,
    })
    const data = await response.json().catch(() => null)
    return { ok: response.ok && data !== null, status: response.status, data }
  } catch {
    signal?.throwIfAborted()
    return { ok: false, status: null, data: null }
  }
}
export async function doctor(ctl, path, signal, url) {
  const r = await run(
    ctl,
    ['doctor', '--config', path, '--api-url', url, '--json'],
    signal,
    { ...process.env, AZIMUTH_CONFIG: path, CORTEX_CONFIG: path },
  )
  const data = parsed(r)
  return {
    ok: r.ok && data?.ok === true,
    version: typeof data?.version === 'string' ? data.version : null,
    platforms: Array.isArray(data?.platforms)
      ? data.platforms.filter((x) => typeof x === 'string')
      : [],
    checks: Array.isArray(data?.checks)
      ? data.checks.map(({ id, status }) => ({ id, status }))
      : [],
    code: r.code ?? (r.ok ? 0 : null),
    error: r.error ?? (data === null ? 'invalid doctor JSON' : null),
  }
}
export async function status(config, args, signal) {
  const url = base(config),
    path = configPath()
  const [ctl, cfg, health, summary] = await Promise.all([
    azimuthExecutable(),
    readConfig(),
    request(url, '/v1/health', { signal }),
    request(url, '/v1/status', { signal }),
  ])
  const live = health.ok ? health : await request(url, '/health', { signal })
  const [version, diagnosis] = await Promise.all([
    run(ctl, ['--version'], signal),
    doctor(ctl, path, signal, url),
  ])
  const valid =
    live.ok &&
    typeof live.data === 'object' &&
    (live.data.service === 'cortex' || typeof live.data.ok === 'boolean')
  const updates = await (await import('./update.js')).updateStatus(config, signal)
  const adapters = Object.keys(cfg?.providers ?? {})
  const remote = summary.ok ? summary.data : null
  const names = (list) =>
    Array.isArray(list) ? list.filter((x) => typeof x === 'string') : []
  const workspaces = [
    ...names([cfg?.workspace]),
    ...names(
      (Array.isArray(cfg?.sessions) ? cfg.sessions : []).map(
        (s) => s?.workspace,
      ),
    ),
  ]
  return {
    installed: Boolean(ctl),
    version: version.ok ? version.stdout : diagnosis.version,
    alive: valid,
    healthy: valid ? live.data.ok !== false : null,
    apiUrl: url,
    config: { path, found: cfg !== null },
    adapters: [
      ...new Set([
        ...adapters,
        ...diagnosis.platforms,
        ...names(remote?.adapters),
      ]),
    ],
    workspaces: [...new Set([...workspaces, ...names(remote?.workspaces)])],
    managed: Boolean(azimuthEnv('SESSION_ID')),
    doctor: diagnosis,
    updates,
    next: !ctl
      ? 'Use azimuth_setup for the installation plan.'
      : !cfg
        ? 'Run azimuth_setup with a target dataDir.'
        : !diagnosis.ok
          ? 'Inspect azimuthctl doctor for this config.'
          : !valid
            ? 'Start the Azimuthd service using this config.'
            : live.data.ok === false
              ? 'Inspect Azimuthd health diagnostics.'
              : 'Ready.',
  }
}
