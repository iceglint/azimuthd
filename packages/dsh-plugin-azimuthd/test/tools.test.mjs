import test from 'node:test'
import assert from 'node:assert/strict'
import { createServer } from 'node:http'
import { once } from 'node:events'
import {
  mkdtemp,
  writeFile,
  readFile,
  stat,
  rm,
  symlink,
} from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, resolve, dirname } from 'node:path'
import { createRequire } from 'node:module'
import { apply, inject } from '../lib/index.js'
import { status } from '../lib/runtime.js'
import { setup } from '../lib/setup.js'
import { control } from '../lib/control.js'
const signal = new AbortController().signal

async function sandbox(t) {
  const dir = await mkdtemp(join(tmpdir(), 'cortex-plugin-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  for (const key of [
    'PATH',
    'CORTEX_API_URL',
    'CORTEX_CONFIG',
    'AZIMUTH_TASK_TOKEN',
    'CORTEX_SERVICE_TOKEN',
    "AZIMUTH_TASK_API_URL", "AZIMUTH_HOST_OPS",
    'CORTEX_SESSION_ID',
    'AZIMUTHD_NO_UPDATE_CHECK',
  ]) {
    const old = process.env[key]
    t.after(() => {
      if (old === undefined) delete process.env[key]
      else process.env[key] = old
    })
    delete process.env[key]
  }
  Object.assign(process.env, {
    PATH: dir,
    AZIMUTHD_NO_UPDATE_CHECK: '1',
    CORTEX_API_URL: 'http://127.0.0.1:1',
    CORTEX_CONFIG: join(dir, 'missing.json'),
  })
  return dir
}

test('online health fallback, status summary and missing CLI; offline remains actionable', async (t) => {
  const dir = await sandbox(t),
    hits = []
  const server = createServer((req, res) => {
    hits.push(req.url)
    const body = {
      '/health': { ok: true, service: 'cortex' },
      '/v1/status': { adapters: ['slack'], workspaces: ['project'] },
    }[req.url]
    res
      .writeHead(body ? 200 : 404, { 'Content-Type': 'application/json' })
      .end(JSON.stringify(body ?? {}))
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => server.close())
  const cfg = { apiUrl: 'http://127.0.0.1:' + server.address().port }
  await writeFile(
    process.env.CORTEX_CONFIG,
    JSON.stringify({ providers: { mock: {} }, sessions: [{ workspace: dir }] }),
  )
  const r = await status(cfg, {}, signal)
  assert.equal(r.alive, true)
  assert.equal(r.healthy, true)
  assert.equal(r.installed, false)
  assert.deepEqual(r.adapters, ['mock', 'slack'])
  assert.deepEqual(r.workspaces, [dir, 'project'])
  assert(hits.includes('/v1/health'))
  assert.equal((await status({}, {}, signal)).alive, false)
  assert.equal((await setup({}, {}, signal)).install_required, true)
})

test('setup honors frozen argv, never writes on preview, verifies real file modes and doctor exit', async (t) => {
  const dir = await sandbox(t)
  const script = async (name, body) =>
    writeFile(join(dir, name), '#!' + process.execPath + '\n' + body, {
      mode: 0o700,
    })
  await script('python3', "console.log('Python 3.11.1')")
  await symlink(process.execPath, join(dir, 'dsh'))
  // Contract peer for the separately released Python CLI; exercises actual child processes and files.
  await script(
    'azimuthctl',
    `const fs=require('node:fs');const a=process.argv.slice(2),val=k=>a[a.indexOf(k)+1];
const d=val('--data-dir'), exe=val('--dsh-executable')
if(a[0]==='doctor'){const cfg=JSON.parse(fs.readFileSync(val('--config')));console.log(JSON.stringify({ok:!!cfg.harnesses,version:'test-cli',checks:[]}));}
else if(a[0]==='init'){
 if(a.filter(x=>x==='--platform').length!==2 || val('--harness')!=='dsh'||val('--policy-pack')!=='execution-closure'||!a.includes('--enable-dreaming'))process.exit(2);
 if(!a.includes('--dry-run')){fs.mkdirSync(d,{mode:0o700});for(const [name,data] of Object.entries({'config.json':{harnesses:{dsh:{executable:exe}},dsh_executable:exe,dreaming_config:d+'/dreaming.json'},'routes.json':{defaults:{policy_packs:[val('--policy-pack')]}},'dreaming.json':{}}))fs.writeFileSync(d+'/'+name,JSON.stringify(data),{mode:0o600})}
 console.log(JSON.stringify({ok:true,dry_run:a.includes('--dry-run')}))
}else process.exit(2)`,
  )
  const opts = {
    dataDir: join(dir, 'data'),
    platforms: ['mock', 'slack'],
    enableDreaming: true,
    policyPacks: ['execution-closure'],
  }
  const dry = await setup({}, opts, signal)
  assert.equal(dry.initPreview.dry_run, true)
  assert.equal(dry.install, "python3 -m pip install 'azimuthd[slack]'")
  await assert.rejects(stat(opts.dataDir), { code: 'ENOENT' })
  await assert.rejects(setup({}, { apply: true }, signal), /explicit dataDir/)
  const result = await setup({}, { ...opts, apply: true }, signal)
  assert.equal(result.ok, true)
  assert.equal(result.doctor.ok, true)
  assert.equal(result.applied, true)
  assert.equal((await stat(opts.dataDir)).mode & 0o777, 0o700)
  for (const f of ['config.json', 'routes.json', 'dreaming.json'])
    assert.equal((await stat(join(opts.dataDir, f))).mode & 0o777, 0o600)
})

test('HTTP event identity, rejection and ambiguous writes never fall back to local DB', async (t) => {
  await sandbox(t)
  process.env.AZIMUTH_TASK_TOKEN = 'test-task'
  process.env.CORTEX_SERVICE_TOKEN = 'test-service'
  const calls = []
  const server = createServer(async (req, res) => {
    calls.push([req.method, req.url, req.headers])
    let buf = ''
    for await (const chunk of req) buf += chunk
    const body = buf ? JSON.parse(buf) : { subscriptions: [] }
    res
      .writeHead(body.subject === 'reject' ? 403 : 200, {
        'content-type': 'application/json',
      })
      .end(JSON.stringify(body))
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => server.close())
  const cfg = { apiUrl: 'http://127.0.0.1:' + server.address().port }
  assert.deepEqual(
    (await control(cfg, { action: 'events_list' }, signal)).result,
    { subscriptions: [] },
  )
  const event = {
    type: 'test',
    event_id: 'one',
    subject: 'local',
    payload: { x: 1 },
  }
  assert.deepEqual(
    (await control(cfg, { action: 'events_publish', event }, signal)).result,
    event,
  )
  assert.equal(
    (
      await control(
        cfg,
        { action: 'events_publish', event: { ...event, subject: 'reject' } },
        signal,
      )
    ).status,
    403,
  )
  assert.equal(calls.length, 3)
  assert.equal(calls[0][2]['x-azimuth-task'], 'test-task')
  assert.equal(calls[1][2]['x-azimuth-service'], 'test-service')
})

test('subscription read can resolve a lease through the CLI against the same API', async (t) => {
  const dir = await sandbox(t)
  process.env.CORTEX_SESSION_ID = 'local'
  const server = createServer((req, res) => res.writeHead(401).end('{}'))
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => server.close())
  const apiUrl = 'http://127.0.0.1:' + server.address().port
  await writeFile(
    join(dir, 'cortexctl'),
    '#!' +
      process.execPath +
      '\nconsole.log(JSON.stringify(process.argv.slice(2)))',
    { mode: 0o700 },
  )
  assert.deepEqual(
    await control({ apiUrl }, { action: 'events_list' }, signal),
    {
      ok: true,
      transport: 'cli',
      result: ['events', 'subscriptions', '--api-url', apiUrl, '--json'],
    },
  )
})

test('managed catalog follows the current lease, including revocation', async (t) => {
  await sandbox(t)
  const catalog = { notes: [{ name: 'read' }] }
  const server = createServer((req, res) => {
    assert.equal(req.url, '/v1/grant')
    const ok = req.headers['x-azimuth-task'] === 'active'
    res.writeHead(ok ? 200 : 403, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify(ok ? { plugin_catalog: catalog } : {}))
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => server.close())
  process.env.AZIMUTH_TASK_API_URL = 'http://127.0.0.1:' + server.address().port
  const query = () => control({}, { action: 'plugins_list' }, signal)
  process.env.AZIMUTH_TASK_TOKEN = 'active'
  assert.deepEqual((await query()).result, catalog)
  process.env.AZIMUTH_TASK_TOKEN = 'revoked'
  assert.deepEqual(await query(), { ok: false, transport: 'http', status: 403 })
})

test('CLI-only catalogs and Dreaming preserve argv and decode JSON', async (t) => {
  const dir = await sandbox(t)
  await writeFile(
    join(dir, 'cortexctl'),
    '#!' +
      process.execPath +
      '\nconsole.log(JSON.stringify(process.argv.slice(2)))',
    { mode: 0o700 },
  )
  const cfg = {
    pluginsDir: dir,
    dreamConfig: join(dir, 'dreaming.json'),
  }
  for (const [args, argv] of [
    [{ action: 'packs' }, ['packs', 'list']],
    [
      { action: 'packs', id: 'execution-closure' },
      ['packs', 'render', 'execution-closure'],
    ],
    [
      { action: 'dream_plan', id: 'daily' },
      ['dream', 'plan', '--config', cfg.dreamConfig, 'daily'],
    ],
    [
      { action: 'dream_status' },
      ['dream', 'status', '--config', cfg.dreamConfig],
    ],
    [
      { action: 'plugins_list' },
      [
        'plugins',
        'list',
        '--plugins-dir',
        dir,
      ],
    ],
  ])
    assert.deepEqual((await control(cfg, args, signal)).result, [
      ...argv,
      '--json',
    ])

  await writeFile(process.env.CORTEX_CONFIG, JSON.stringify({ plugins_dir: dir }))
  assert.deepEqual((await control({}, { action: "plugins_list" }, signal)).result,
    ["plugins", "list", "--plugins-dir", dir, "--json"])
})

test('apply refuses to register host tools or prompt sections without host operations', async (t) => {
  await sandbox(t)
  const { Context } = await import(host.resolve('@deepseek-ai/cordis'))
  for (const [label, cfg, env] of [
    ["no host operations", {}, { AZIMUTH_HOST_OPS: "0" }],
  ]) {
    for (const [k, v] of Object.entries(env)) process.env[k] = v
    const ctx = new Context(),
      tools = new Map(),
      sections = new Map()
    ctx.provide('tools', {
      register: (x) => {
        tools.set(x.name, x)
        return () => tools.delete(x.name)
      },
    })
    ctx.provide('systemPrompt', {
      section: (x) => {
        sections.set(x.name, x)
        return () => sections.delete(x.name)
      },
    })
    ctx.provide('sandboxPolicy', {
      resolve: () => ({ mode: 'danger-full-access' }),
    })
    const fiber = ctx.plugin({ inject, apply }, cfg)
    await fiber
    assert.equal(tools.size, 0, `${label} must register 0 tools`)
    assert.equal(sections.size, 0, `${label} must register 0 prompt sections`)
    await ctx.fiber.dispose()
    for (const k of Object.keys(env)) delete process.env[k]
  }
})

const host = createRequire(
  join(
    process.env.DSH_RUNTIME_ROOT ??
      resolve(dirname(process.execPath), '../..'),
    'package.json',
  ),
)

test('DSH admission uses the package range including the target prerelease', async () => {
  const { evaluatePluginCompatibility } = await import(host.resolve('@deepseek-ai/dsh-app-boot'))
  const manifest = JSON.parse(await readFile(new URL('../package.json', import.meta.url)))
  for (const [version, allowed] of [['0.2.2-rc.5', true], ['0.2.2', true], ['0.2.9', true], ['0.3.0', false]]) {
    assert.equal(evaluatePluginCompatibility(manifest, {}, version) === undefined, allowed)
  }
})

test('real Cordis registration, argument validation, optional critic and disposal', async (t) => {
  await sandbox(t)
  const { Context } = await import(host.resolve('@deepseek-ai/cordis'))
  const ctx = new Context(),
    tools = new Map(),
    sections = new Map()
  const register = (map, x) => {
    map.set(x.name, x)
    return () => map.delete(x.name)
  }
  ctx.provide('tools', { register: (x) => register(tools, x) })
  ctx.provide('systemPrompt', { section: (x) => register(sections, x) })
  ctx.provide('sandboxPolicy', {
    resolve: () => ({ mode: 'danger-full-access' }),
  })
  assert.throws(() => apply(ctx, { enableTurnCritic: 'yes' }), /Invalid/)
  const agent = {
    session: {},
    messages: [],
    steer(m) {
      this.messages.push(m)
    },
  }
  async function stop(turn) {
    ctx.emit('session/event', agent.session, {
      type: 'assistant/message',
      data: { turn, message: { content: [] } },
    })
    await ctx.serial('agent/turn-stopping', { agent, turn, signal })
  }
  // Opt-in aliases use the same validation and handlers; default is canonical only.
  const legacyFiber = ctx.plugin({ inject, apply }, { legacyToolAliases: true })
  await legacyFiber
  assert.deepEqual([...tools.keys()].sort(), [
    'azimuth_control', 'azimuth_setup', 'azimuth_status', 'cortex_control', 'cortex_setup', 'cortex_status',
  ])
  await assert.rejects(tools.get('cortex_setup').execute({ apply: 'yes' }, { signal }), /Invalid/)
  await legacyFiber.dispose()
  for (const enabled of [false, true]) {
    const fiber = ctx.plugin({ inject, apply }, { enableTurnCritic: enabled })
    await fiber
    assert.deepEqual([...tools.keys()].sort(), ['azimuth_control', 'azimuth_setup', 'azimuth_status'])
    assert.equal(sections.size, 1)
    await assert.rejects(
      tools.get('azimuth_setup').execute({ apply: 'yes' }, { signal }),
      /Invalid/,
    )
    await stop(1)
    await stop(1)
    assert.equal(agent.messages.length, enabled ? 1 : 0)
    await fiber.dispose()
    assert.equal(tools.size, 0)
    assert.equal(sections.size, 0)
    await stop(2)
    assert.equal(agent.messages.length, enabled ? 1 : 0)
  }
  await ctx.fiber.dispose()
})

test('Surface publishes nine canonical names and only opts legacy names in explicitly', async (t) => {
  await sandbox(t)
  for (const enabled of [false, true]) {
    const registry = new Map()
    const ctx = {
      inject() {},
      systemPrompt: { section() {} },
      tools: { register(tool) { registry.set(tool.name, tool) } },
      effect(fn) { fn() },
    }
    apply(ctx, { attachSurface: true, legacyToolAliases: enabled })
    const names = ['attach', 'control', 'detach', 'history', 'preferences', 'send', 'setup', 'status', 'watch']
    assert.deepEqual([...registry.keys()].sort(),
      names.map((name) => 'azimuth_' + name)
        .concat(enabled ? names.map((name) => 'cortex_' + name) : []))
  }
})
