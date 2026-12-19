import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { readFile } from 'node:fs/promises'
import { join } from 'node:path'
const profile = 'cortex-test'
const dir = join(process.env.DSH_HOME, 'profiles', profile)
const name = 'dsh-plugin-azimuthd'
const manifest = JSON.parse(await readFile(join(dir, 'package.json')))
assert(manifest.dsh.profile.bundles.includes(name))
const host = createRequire(join(process.argv[2], 'package.json'))
const { runProfile } = await import(
  host.resolve('@deepseek-ai/dsh/profile-boot')
)
const { loadLayeredEnv } = await import(
  host.resolve('@deepseek-ai/dsh-app-boot')
)
const { ctx } = await runProfile({
  environment: loadLayeredEnv('dsh'),
  profile,
  patchFiles: [],
  args: [],
})
try {
  const names = ['azimuth_status', 'azimuth_setup', 'azimuth_control']
  const registered = ctx.tools.schemas().map((x) => x.name)
  for (const n of names) assert(registered.includes(n), n + ' not registered')
  const assembly = await ctx.systemPrompt.assemble({})
  assert(assembly.sections.some((s) => s.name === 'azimuthd'))
  const call = await ctx.tools.execute({
    calls: [
      {
        type: 'tool-call',
        id: 'smoke',
        name: 'azimuth_status',
        arguments: '{}',
      },
    ],
    signal: new AbortController().signal,
  })
  assert.equal(
    call.results[0].result.isError,
    false,
    JSON.stringify(call.results[0].result.error),
  )
  const result = call.results[0].result.value
  assert.equal(result.alive, false)
  assert.equal(result.config.path, process.env.CORTEX_CONFIG)
  console.log(
    'azimuth_status called from the installed registry: offline endpoint correctly diagnosed.',
  )
  console.log(
    'Loaded installed profile: ' +
      names.join(', ') +
      '; fixed system section present.',
  )
} finally {
  await ctx.fiber.dispose()
}
