import { stat, readFile } from 'node:fs/promises'
import { isAbsolute, join } from 'node:path'
import {
  base,
  defaultDir,
  parsed,
  doctor,
  dshExecutable,
  executable,
  azimuthExecutable,
  run,
} from './runtime.js'

// The release CLI owns provider factories, route defaults and configuration migrations.
export async function setup(config, args, signal) {
  const {
    dataDir = defaultDir(),
    workspace = join(dataDir, 'workspace'),
    platforms = ['mock'],
    policyPacks,
    enableDreaming = false,
    apply = false,
  } = args
  if (!isAbsolute(dataDir) || !isAbsolute(workspace))
    throw Error('Use absolute dataDir and workspace paths')
  if (apply && !args.dataDir) throw Error('apply requires an explicit dataDir')
  if (!platforms.length) throw Error('Select at least one platform')
  const [python, dsh, ctl] = await Promise.all([
    executable('python3'),
    dshExecutable(),
    azimuthExecutable(),
  ])
  const v = await run(python, ['--version'], signal)
  const match = /^Python (\d+)\.(\d+)/.exec(v.stdout ?? '')
  const supported =
    !!match && (+match[1] > 3 || (+match[1] === 3 && +match[2] >= 11))
  const extras = [...new Set(platforms.filter((x) => x !== 'mock'))]
  const pkg =
    'azimuthd' + (extras.length ? '[' + extras.join(',') + ']' : '')
  const argv = [
    'init',
    '--data-dir',
    dataDir,
    '--workspace',
    workspace,
    ...platforms.flatMap((p) => ['--platform', p]),
    '--api-url',
    base(config),
    '--json',
    '--harness',
    'dsh',
    '--dsh-executable',
    dsh ?? 'dsh',
  ]
  if (policyPacks !== undefined)
    argv.push(
      ...(policyPacks.length ? policyPacks : ['none']).flatMap((p) => [
        '--policy-pack',
        p,
      ]),
    )
  if (enableDreaming) argv.push('--enable-dreaming')
  const path = join(dataDir, 'config.json'),
    routes = join(dataDir, 'routes.json')
  const plan = {
    python: { version: v.stdout ?? null, supported },
    dsh,
    cortexctl: ctl,
    install: "python3 -m pip install '" + pkg + "'",
    init: [ctl ?? 'azimuthctl', ...argv],
    preview: {
      config: path,
      routes,
      workspace,
      platforms,
      preferred_harness: 'dsh',
      dsh_executable: dsh,
      policy_packs: policyPacks ?? 'default',
      enable_dreaming: enableDreaming,
    },
    applied: false,
  }
  if (!ctl)
    return { ...plan, ok: false, install_required: true, next: plan.install }
  if (!apply)
    return {
      ...plan,
      initPreview: parsed(await run(ctl, [...argv, '--dry-run'], signal)),
    }
  if (!supported || !dsh || !ctl)
    return {
      ...plan,
      ok: false,
      next: 'Install the missing prerequisites, then repeat setup.',
    }
  signal?.throwIfAborted()
  const init = await run(ctl, argv, signal, {
    ...process.env,
    AZIMUTH_CONFIG: path,
    CORTEX_CONFIG: path,
  })
  if (!init.ok)
    return {
      ...plan,
      ok: false,
      error: 'Azimuthd init failed',
      code: init.code ?? null,
    }
  const actual = JSON.parse(await readFile(path, 'utf8'))
  const route = JSON.parse(await readFile(routes, 'utf8'))
  const files = [
    path,
    routes,
    ...(enableDreaming ? [actual.dreaming_config] : []),
  ]
  const modes = await Promise.all(
    [dataDir, ...files].map(async (p) => (await stat(p)).mode & 0o777),
  )
  if (
    modes[0] !== 0o700 ||
    modes.slice(1).some((m) => m !== 0o600) ||
    actual.dsh_executable !== dsh ||
    actual.harnesses?.dsh?.executable !== dsh ||
    !route.defaults
  )
    throw Error(
      'Initialized configuration differs from the Azimuthd DSH contract; inspect the target directory.',
    )
  const check = await doctor(ctl, path, signal, base(config))
  return {
    ...plan,
    applied: true,
    ok: check.ok,
    doctor: check,
    next: check.ok
      ? 'Set AZIMUTH_CONFIG to the generated config path.'
      : 'Inspect azimuthctl doctor for the generated config.',
  }
}
