import { azimuthEnv } from './runtime.js'
import { randomUUID } from 'node:crypto'
import { lstat, mkdir, readFile, realpath, rename, unlink, writeFile } from 'node:fs/promises'
import { homedir } from 'node:os'
import { dirname, join, relative, resolve, sep } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { azimuthExecutable, base, configPath, dshExecutable, executable, parsed, request, run } from './runtime.js'

const pkg = 'dsh-plugin-azimuthd'
const manifest = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'))
export const pluginVersion = manifest.version
const profileName = /^[A-Za-z0-9][A-Za-z0-9_.-]*$/
const hour = 3600_000
const inflight = new Map()
const read = async (path) => {
  try { return JSON.parse(await readFile(path, 'utf8')) } catch { return null }
}
const home = () => resolve(process.env.DSH_HOME || join(homedir(), '.dsh'))
const noCheck = () => process.env.AZIMUTHD_NO_UPDATE_CHECK === '1'
const restricted = (cfg) => (cfg.accessTier && cfg.accessTier !== 'private') ||
  azimuthEnv('PUBLIC_SESSION') === '1' ||
  azimuthEnv('SEMI_PUBLIC_SESSION') === '1' ||
  Boolean(azimuthEnv('PLUGIN_WORKSPACE'))
const managed = () => Boolean(azimuthEnv('SESSION_ID') || azimuthEnv('TASK_TOKEN') || azimuthEnv('MANAGED_EXECUTION') === '1')
const noInstall = () => process.env.AZIMUTHD_NO_AUTO_UPDATE === '1' ||
  process.env.CI?.toLowerCase() === 'true'
const registry = (cfg, useEnv = true) => {
  const u = new URL((useEnv && process.env.AZIMUTHD_NPM_REGISTRY_URL) || cfg.npmRegistryUrl || 'https://registry.npmjs.org')
  if (!['http:', 'https:'].includes(u.protocol) || u.username || u.password ||
      u.pathname !== '/' || u.search || u.hash)
    throw Error('npmRegistryUrl must be an HTTP(S) origin without credentials')
  return u.origin
}

export function validateUpdate(config) {
  if (config.autoUpdateIntervalHours !== undefined &&
      (!Number.isFinite(config.autoUpdateIntervalHours) || config.autoUpdateIntervalHours < 1 ||
      config.autoUpdateIntervalHours > 168))
    throw Error('autoUpdateIntervalHours must be 1..168')
  if (config.autoUpdateProfile !== undefined && !profileName.test(config.autoUpdateProfile))
    throw Error('Invalid autoUpdateProfile')
  if (config.npmRegistryUrl !== undefined)
    registry({ npmRegistryUrl: config.npmRegistryUrl }, false)
}

function tuple(v) {
  if (typeof v !== 'string') return null
  const match = /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/.exec(v)
  return match?.[0] === v ? match.slice(1).map(BigInt) : null
}

export function choose(versions, current = '0.0.0', scope = 'stable') {
  const compare = (a, b) => {
    for (let i = 0; i < 3; i++) if (a[i] !== b[i]) return a[i] > b[i] ? 1 : -1
    return 0
  }
  const initial = tuple(current)
  if (!initial) return null
  let best = initial, target = null
  for (const v of versions) {
    const n = tuple(v)
    if (!n || compare(n, best) <= 0 || (scope !== 'stable' && n[0] !== initial[0]) ||
        (scope === 'patch' && n[1] !== initial[1])) continue
    best = n
    target = v
  }
  return target
}

async function write(path, value) {
  const temp = path + '.' + randomUUID()
  try {
    await writeFile(temp, JSON.stringify(value) + '\n', { flag: 'wx', mode: 0o600 })
    await rename(temp, path)
  } finally {
    await unlink(temp).catch(() => {})
  }
}

async function npmCatalog(cfg, interval = 24) {
  if (noCheck() || restricted(cfg)) return { versions: [], check: 'disabled_by_env' }
  let url
  try { url = registry(cfg) } catch { return { versions: [], check: 'invalid_registry' } }
  const path = join(home(), '.azimuthd-npm-update.json')
  const key = path + '|' + url
  const cached = await read(path)
  if (cached?.origin === url && Array.isArray(cached.versions) && Date.now() - cached.at < interval * hour)
    return cached
  if (inflight.has(key)) return inflight.get(key)
  const pending = (async () => {
    let result = { origin: url, at: Date.now(), check: 'offline', versions: [] }
    try {
      const r = await fetch(url + '/' + pkg, { signal: AbortSignal.timeout(2000) })
      if (r.ok) {
        const data = await r.json()
        if (!data?.versions || typeof data.versions !== 'object' || Array.isArray(data.versions))
          throw Error('invalid npm catalog')
        result = { ...result, check: 'checked', versions: Object.keys(data.versions).filter(tuple) }
      }
    } catch {}
    try {
      await mkdir(dirname(path), { mode: 0o700, recursive: true })
      await write(path, result)
    } catch {}
    return result
  })()
  inflight.set(key, pending)
  try { return await pending } finally { inflight.delete(key) }
}

export async function profile(cfg, modulePath = fileURLToPath(import.meta.url)) {
  const root = join(home(), 'profiles')
  const rel = relative(await realpath(root).catch(() => root), modulePath).split(sep)
  const inferred = rel[1] === 'node_modules' ? rel[0] : null
  if (inferred?.toLowerCase() === 'desktop') return null
  const name = cfg.autoUpdateProfile ?? inferred
  if (!name || !profileName.test(name) || name.toLowerCase() === 'desktop') return null
  const path = join(root, name)
  if (!(await lstat(path).catch(() => null))?.isDirectory()) return null
  const p = await read(join(path, 'package.json'))
  if (!p?.dependencies?.[pkg] && !p?.devDependencies?.[pkg]) return null
  const installed = await read(join(path, 'node_modules', pkg, 'package.json'))
  return tuple(installed?.version) ? { name, path, installed: installed.version } : null
}

export async function autoUpdate(cfg, modulePath) {
  if (cfg.autoUpdate !== true || noInstall() || noCheck() || restricted(cfg) || managed())
    return { status: 'disabled' }
  const location = await profile(cfg, modulePath)
  if (!location) return { status: 'profile_unavailable' }
  const catalog = await npmCatalog(cfg, cfg.autoUpdateIntervalHours ?? 24)
  if (catalog.check !== 'checked') return { status: catalog.check }
  const lock = join(location.path, '.azimuthd-update.lock')
  const flock = await executable('flock')
  if (!flock) return { status: 'installer_unavailable' }
  if ((await lstat(lock).catch(() => null))?.isSymbolicLink())
    return { status: 'unsafe_lock' }
  const settings = { ...process.env, npm_config_registry: catalog.origin, NPM_CONFIG_REGISTRY: catalog.origin }
  // Own the shared profile lock across read, update, verification and failure
  // write. A worker also avoids editing its own imported package image.
  const result = await run(flock, ['--nonblock', '--no-fork', '--conflict-exit-code', '75', lock,
    process.execPath, fileURLToPath(import.meta.url), location.name, catalog.origin,
    cfg.autoUpdateScope ?? 'stable'], AbortSignal.timeout(140_000), settings).catch(() => ({ ok: false }))
  if (result.code === 75) return { status: 'locked' }
  return parsed(result) ?? { status: 'failed' }
}

async function updateUnderLock(name, origin, scope) {
  if (noInstall() || noCheck() || restricted({}) || managed()) return { status: 'disabled' }
  const location = await profile({ autoUpdateProfile: name })
  if (!location) return { status: 'profile_unavailable' }
  const catalog = await read(join(home(), '.azimuthd-npm-update.json'))
  if (catalog?.origin !== origin || !Array.isArray(catalog.versions)) return { status: 'catalog_changed' }
  const statePath = join(location.path, '.azimuthd-update.json')
  const state = await read(statePath) ?? {}
  const versions = catalog.versions.filter((v) => !Object.hasOwn(state.failed ?? {}, v))
  const target = choose(versions, location.installed, scope)
  if (!target) return { status: choose(catalog.versions, location.installed, scope) ? 'blocked_failed_version' : 'up_to_date' }
  const retryAfterMs = (state.retry?.[target] ?? 0) - Date.now()
  if (retryAfterMs > 0) return { status: 'retry_later', retryAfterMs }
  const dsh = await dshExecutable()
  if (!dsh) return { status: 'installer_unavailable' }
  const result = await runUpdateInstaller(dsh, ['plugin', '--profile', name, 'add', pkg + '@' + target])
  const installed = (await profile({ autoUpdateProfile: name }))?.installed
  const outcome = installerOutcome(result, installed, target, state)
  await write(statePath, outcome.state)
  return { status: outcome.state.status, target, installed, retryAfterMs: outcome.retryAfterMs }
}

export async function runUpdateInstaller(file, args, timeout = 120_000) {
  const signal = AbortSignal.timeout(timeout)
  return run(file, args, signal).catch(() => ({ ok: false, code: signal.aborted ? 'timeout' : 'installer_error' }))
}

export function installerOutcome(result, installed, target, state, now = Date.now()) {
  const next = { ...state, target, failed: { ...state.failed }, retry: { ...state.retry } }
  delete next.retry[target]
  if (result.ok && installed === target) {
    next.status = 'updated'
  } else if (result.ok) {
    // DSH reported a completed installation, but the installed manifest
    // contradicts it. Unlike transport errors, this is version-specific.
    next.status = 'failed'
    next.failed[target] = now
  } else {
    // npm/DSH provides no stable exit code distinguishing a broken version
    // from network/process failure. An unverified attempt is retryable.
    next.status = 'retry_later'
    const retryAfterMs = 300_000
    next.retry[target] = now + retryAfterMs
    return { state: next, retryAfterMs }
  }
  return { state: next }
}

if (process.argv.length === 5 && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  const [name, origin, scope] = process.argv.slice(2)
  if (['stable', 'minor', 'patch'].includes(scope))
    console.log(JSON.stringify(await updateUnderLock(name, origin, scope)))
}

export async function updateStatus(cfg, signal) {
  if (restricted(cfg)) return { status: 'unavailable_in_public' }
  const npm = npmCatalog(cfg)
  const remote = async () => {
    if (managed()) {
      const token = azimuthEnv('TASK_TOKEN')
      if (token) {
        const r = await request(base(cfg), '/v1/update',
          { signal, headers: { 'X-Cortex-Task': token } })
        return r.ok ? r.data : null
      }
      return parsed(await run(await executable('azimuth-task'), ['update-status', '--json'],
        signal, { ...process.env, AZIMUTH_API_BASE_URL: base(cfg), CORTEX_API_BASE_URL: base(cfg) }))
    }
    return parsed(await run(await azimuthExecutable(), ['update', '--status', '--config', configPath(), '--json'], signal))
  }
  const [catalog, core, location] = await Promise.all([npm, remote(), profile(cfg)])
  const latest = choose(catalog.versions)
  return {
    pluginVersion, installedPluginVersion: location?.installed ?? pluginVersion,
    latestNpm: latest ?? core?.latest_npm ?? null, latestPypi: core?.latest_pypi ?? null,
    coreVersion: core?.current ?? null,
    versionDrift: core?.current ? core.current !== pluginVersion : null,
    restartPending: location ? location.installed !== pluginVersion : false,
    autoUpdate: cfg.autoUpdate === true, autoUpdateScope: cfg.autoUpdateScope ?? 'stable',
    autoUpdateIntervalHours: cfg.autoUpdateIntervalHours ?? 24,
    check: catalog.check,
  }
}
