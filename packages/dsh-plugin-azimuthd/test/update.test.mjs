import test from 'node:test'
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { apply } from '../lib/index.js'
import { control } from '../lib/control.js'
import { status } from '../lib/runtime.js'
import { autoUpdate, choose, installerOutcome, pluginVersion, profile, runUpdateInstaller } from '../lib/update.js'
const pkg = 'dsh-plugin-azimuthd'

async function setup(t, handler) {
  const dir = await mkdtemp(join(tmpdir(), 'azimuthd-npm-update-'))
  const saved = { ...process.env }
  for (const key of Object.keys(process.env)) {
    if (key.startsWith('AZIMUTHD_') || key.startsWith('CORTEX_') || key === 'CI')
      delete process.env[key]
  }
  Object.assign(process.env, { DSH_HOME: dir, PATH: dir + ':' + saved.PATH,
    CORTEX_CONFIG: join(dir, 'not-configured.json'), CORTEX_API_URL: 'http://127.0.0.1:1' })
  const server = createServer(handler)
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(async () => {
    for (const key of Object.keys(process.env)) if (!Object.hasOwn(saved, key)) delete process.env[key]
    Object.assign(process.env, saved)
    server.closeAllConnections()
    await new Promise((resolve) => server.close(resolve))
    await rm(dir, { recursive: true, force: true })
  })
  return { dir, npmRegistryUrl: 'http://127.0.0.1:' + server.address().port }
}

test('update schema and stable ranges are strict', () => {
  assert.throws(() => apply({}, { autoUpdate: 'true' }), /Invalid/)
  assert.throws(() => apply({}, { autoUpdateIntervalHours: 0 }), /1..168/)
  assert.throws(() => apply({}, { autoUpdateIntervalHours: NaN }), /1..168/)
  assert.throws(() => apply({}, { autoUpdateScope: 'next' }), /Invalid/)
  assert.throws(() => apply({}, { autoUpdateProfile: '../../x' }), /Invalid/)
  assert.throws(() => apply({}, { npmRegistryUrl: 'https://user:pw@example.org/' }), /origin/)
  const versions = ['0.2.11', '0.3.0', '1.0.0', '2.0.0-rc.1', '7.0.0+test']
  assert.equal(choose(versions, '0.2.1', 'patch'), '0.2.11')
  assert.equal(choose(versions, '0.2.1', 'minor'), '0.3.0')
  assert.equal(choose(versions, '0.2.1', 'stable'), '1.0.0')
})

test('read-only tool uses one cached npm request, combines PyPI and reports version drift', async (t) => {
  let npm = 0
  const { dir, npmRegistryUrl } = await setup(t, (req, res) => {
    if (req.url === '/' + pkg) {
      npm++
      res.end(JSON.stringify({ versions: { '0.3.0': {}, '0.4.0-rc.1': {} } }))
    } else if (req.url === '/v1/update') {
      assert.equal(req.headers['x-azimuth-task'], 'test-lease')
      res.end(JSON.stringify({ current: '0.2.0', latest_pypi: '0.3.0' }))
    } else {
      res.writeHead(404).end()
    }
  })
  process.env.AZIMUTH_TASK_TOKEN = 'test-lease'
  const cfg = { npmRegistryUrl, apiUrl: npmRegistryUrl }
  const reply = await control(cfg, { action: 'update_status' })
  assert.equal(reply.result.pluginVersion, pluginVersion)
  assert.equal(reply.result.latestNpm, '0.3.0')
  assert.equal(reply.result.latestPypi, '0.3.0')
  assert.equal(reply.result.versionDrift, true)
  assert.equal((await status(cfg, {}, new AbortController().signal)).updates.latestNpm, '0.3.0')
  assert.equal(npm, 1)
  const path = join(dir, '.azimuthd-npm-update.json')
  const cache = JSON.parse(await readFile(path))
  cache.at = Date.now() - 25 * 3600_000
  await writeFile(path, JSON.stringify(cache))
  await control(cfg, { action: 'update_status' })
  assert.equal(npm, 2)
  process.env.AZIMUTHD_NO_UPDATE_CHECK = '1'
  assert.equal((await control(cfg, { action: 'update_status' })).result.check, 'disabled_by_env')
  assert.equal(npm, 2)
})

test('bounds a slow registry response including streamed body', async (t) => {
  const { npmRegistryUrl } = await setup(t, (_req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' })
    res.write('{"versions":')
  })
  const start = performance.now()
  const r = await control({ npmRegistryUrl }, { action: 'update_status' })
  assert.equal(r.result.check, 'offline')
  assert(performance.now() - start >= 1800 && performance.now() - start < 3500)
})

test('profile lock, install verification, failed-version quarantine and desktop/managed skip', async (t) => {
  let versions = { '0.2.2': {} }
  const { dir, npmRegistryUrl } = await setup(t, (_req, res) => res.end(JSON.stringify({ versions })))
  const name = join(dir, 'profiles/tui')
  const p = join(name, 'node_modules', pkg, 'package.json')
  await mkdir(join(name, 'node_modules', pkg), { recursive: true })
  await writeFile(join(name, 'package.json'), JSON.stringify({ dependencies: { [pkg]: '0.2.1' } }))
  await writeFile(p, JSON.stringify({ version: '0.2.1' }))
  await writeFile(join(dir, 'dsh'), '#!' + process.execPath + '\n' + `
    const fs=require('node:fs')
    const [cmd,flag,p,op,spec] = process.argv.slice(2)
    if(cmd!=='plugin'||flag!=='--profile'||p!=='tui'||op!=='add') process.exit(5)
    const v = spec.split('@')[1]
    fs.appendFileSync(${JSON.stringify(join(dir, 'calls'))},v+'\\n')
    if(v==='0.2.3') process.exit(0)
    if(v==='0.2.4' && !fs.existsSync(${JSON.stringify(join(dir, 'timed-out'))})) {
      fs.writeFileSync(${JSON.stringify(join(dir, 'timed-out'))}, 'first')
      process.kill(process.pid, 'SIGTERM')
    }
    fs.writeFileSync(${JSON.stringify(p)}, JSON.stringify({ version:v }))
  `, { mode: 0o700 })
  const cfg = { autoUpdate: true, npmRegistryUrl, autoUpdateProfile: 'tui' }
  const installed = await Promise.all([autoUpdate(cfg), autoUpdate(cfg)])
  assert.equal(installed.filter((r) => r.status === 'updated').length, 1)
  assert.equal((await profile({}, join(name, 'node_modules', pkg, 'lib/update.js'))).installed, '0.2.2')
  assert.equal((await autoUpdate({ ...cfg, autoUpdateProfile: 'desktop' })).status, 'profile_unavailable')
  process.env.CORTEX_SESSION_ID = 'managed'
  assert.equal((await autoUpdate(cfg)).status, 'disabled')
  delete process.env.CORTEX_SESSION_ID
  process.env.AZIMUTH_HOST_OPS = '0'
  assert.equal((await autoUpdate(cfg)).status, 'disabled')
  delete process.env.AZIMUTH_HOST_OPS
  versions = { '0.2.3': {} }
  await rm(join(dir, '.azimuthd-npm-update.json'))
  assert.equal((await autoUpdate(cfg)).status, 'failed')
  assert.equal((await autoUpdate(cfg)).status, 'blocked_failed_version')
  versions = { '0.2.4': {} }
  await rm(join(dir, '.azimuthd-npm-update.json'))
  assert.equal((await autoUpdate(cfg)).status, 'retry_later')
  assert.equal((await autoUpdate(cfg)).status, 'retry_later')
  const statePath = join(name, '.azimuthd-update.json')
  const state = JSON.parse(await readFile(statePath))
  assert(!Object.hasOwn(state.failed, '0.2.4'))
  state.retry['0.2.4'] = Date.now() - 1
  await writeFile(statePath, JSON.stringify(state))
  assert.equal((await autoUpdate(cfg)).status, 'updated')
  assert.deepEqual((await readFile(join(dir, 'calls'), 'utf8')).split('\n').filter(Boolean),
    ['0.2.2', '0.2.3', '0.2.4', '0.2.4'])
})

test('a timed-out installer attempt only defers the same version', async () => {
  const timedOut = await runUpdateInstaller(process.execPath, ['-e', 'setTimeout(() => {}, 5000)'], 100)
  assert.equal(timedOut.code, 'timeout')
  const attempt = installerOutcome(timedOut, '0.2.1', '0.2.2', {}, 1)
  assert.equal(attempt.state.status, 'retry_later')
  assert(!Object.hasOwn(attempt.state.failed, '0.2.2'))
  const success = await runUpdateInstaller(process.execPath, ['-e', 'process.exit(0)'], 1000)
  const recovered = installerOutcome(success, '0.2.2', '0.2.2', attempt.state)
  assert.equal(recovered.state.status, 'updated')
  assert(!Object.hasOwn(recovered.state.retry, '0.2.2'))
})
