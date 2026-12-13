// Exercise the actual release CLI on PATH, using only disposable local inputs.
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import assert from 'node:assert/strict'
import { control } from '../lib/control.js'
import { setup } from '../lib/setup.js'
const dir = await mkdtemp(join(tmpdir(), 'cortex-cli-interop-'))
process.env.CORTEX_CONFIG = join(dir, 'config.json')
process.env.CORTEX_API_URL = 'http://127.0.0.1:1'
const signal = new AbortController().signal
try {
  const cfg = {
    pluginsDir: join(dir, 'plugins'),
    dreamConfig: join(dir, 'dreaming.json'),
  }
  await mkdir(join(cfg.pluginsDir, 'sample'), { recursive: true })
  await writeFile(
    join(cfg.pluginsDir, 'sample', 'plugin.json'),
    JSON.stringify({ name: 'sample', command: 'sample', access: 'public' }),
  )
  await writeFile(join(dir, 'input.jsonl'), '{"message":"sample"}\n')
  await writeFile(
    cfg.dreamConfig,
    JSON.stringify({
      jobs: [{ id: 'sample', template: 'group_memory', path: 'input.jsonl' }],
    }),
  )
  const invoke = async (action, id) => {
    const r = await control(cfg, { action, id }, signal)
    assert.equal(r.ok, true, JSON.stringify(r))
    return r.result
  }
  const packs = await invoke('packs')
  assert(packs.some((x) => x.id === 'execution-closure'))
  assert((await invoke('packs', 'execution-closure')).length > 0)
  assert.equal((await invoke('dream_plan', 'sample')).count, 1)
  assert(Object.hasOwn(await invoke('dream_status'), 'sample'))
  assert(Object.hasOwn(await invoke('plugins_list'), 'sample'))
  console.log(
    'Real CLI: pack enumeration + rendering, one pending Dreaming item, job status and registry entry verified.',
  )
  if (process.argv.includes('--with-onboarding')) {
    const opts = {
      dataDir: join(dir, 'onboard'),
      platforms: ['mock'],
      enableDreaming: true,
    }
    const dry = await setup({}, opts, signal)
    assert.equal(dry.initPreview?.dry_run, true)
    const r = await setup({}, { ...opts, apply: true }, signal)
    assert.equal(r.applied, true, JSON.stringify(r))
    assert.equal(r.doctor.ok, true, JSON.stringify(r.doctor))
    console.log(
      'Real CLI: onboarding dry run, init, mode checks, and doctor verified.',
    )
  }
} finally {
  await rm(dir, { recursive: true, force: true })
}
