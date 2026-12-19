import { azimuthEnv } from './runtime.js'
import { dirname, join } from 'node:path'
import {
  configPath,
  readConfig,
  base,
  azimuthExecutable,
  parsed,
  request,
  run,
} from './runtime.js'
export const actions = [
  'packs',
  'dream_status',
  'dream_plan',
  'events_list',
  'events_publish',
  'plugins_list',
  'update_status',
]
export async function control(config, { action, event, id }, signal) {
  if (!actions.includes(action)) throw Error('Unknown Azimuthd action')
  if (
    id &&
    (id.startsWith('-') ||
      !['packs', 'dream_status', 'dream_plan'].includes(action))
  )
    throw Error('Invalid pack/job identifier')
  if (action === 'update_status') {
    const { updateStatus } = await import('./update.js')
    return { ok: true, result: await updateStatus(config, signal) }
  }
  if (action === 'plugins_list' && azimuthEnv('TASK_TOKEN')) {
    const r = await request(base(config), '/v1/grant', {
      signal, headers: { 'X-Azimuth-Task': azimuthEnv('TASK_TOKEN') },
    })
    return r.ok && r.data?.plugin_catalog && typeof r.data.plugin_catalog === 'object'
      ? { ok: true, transport: 'http', result: r.data.plugin_catalog }
      : { ok: false, transport: 'http', status: r.status }
  }
  if (action === 'events_list' || action === 'events_publish') {
    const publish = action === 'events_publish'
    if (
      publish &&
      (!event ||
        !['event_id', 'type', 'subject'].every(
          (k) => typeof event[k] === 'string' && event[k],
        ) ||
        !event.payload ||
        typeof event.payload !== 'object' ||
        Array.isArray(event.payload))
    )
      throw Error('Supply event_id, type, subject and a payload object')
    const token =
      azimuthEnv(publish ? 'SERVICE_TOKEN' : 'TASK_TOKEN')
    const headers = token
      ? { [publish ? 'X-Azimuth-Service' : 'X-Azimuth-Task']: token }
      : {}
    const r = await request(
      base(config),
      publish ? '/v1/events' : '/v1/subscriptions',
      {
        method: publish ? 'POST' : 'GET',
        body: publish ? event : undefined,
        headers,
        signal,
      },
    )
    // The official CLI can resolve the lease when DSH inherited only a session id.
    if (
      !publish &&
      !token &&
      azimuthEnv('SESSION_ID') &&
      r.status === 401
    ) {
      const fallback = await run(
        await azimuthExecutable(),
        ['events', 'subscriptions', '--api-url', base(config), '--json'],
        signal,
      )
      const result = parsed(fallback)
      if (fallback.ok && result !== null)
        return { ok: true, transport: 'cli', result }
    }
    return r.ok
      ? { ok: true, transport: 'http', result: r.data }
      : {
          ok: false,
          transport: 'http',
          status: r.status,
          next:
            r.status === 401 || r.status === 403
              ? 'Use an authorized Cortex identity.'
              : publish
                ? 'Check the event receipt before retrying the same event_id.'
                : 'Check the control-plane URL and session lease.',
        }
  }
  // The v0.1 catalog and Dreaming CLI are local; these are not Task API endpoints.
  const cfg = (await readConfig()) ?? {},
    dir = dirname(configPath())
  if (action === 'dream_plan' && !id)
    return { ok: false, next: 'Supply the Dreaming job id.' }
  const dream = [
    '--config',
    config.dreamConfig ?? cfg.dreaming_config ?? join(dir, 'dreaming.json'),
  ]
  const argv = {
    packs: id ? ['packs', 'render', id] : ['packs', 'list'],
    dream_status: ['dream', 'status', ...dream, ...(id ? [id] : [])],
    dream_plan: ['dream', 'plan', ...dream, ...(id ? [id] : [])],
    plugins_list: [
      'plugins',
      'list',
      '--plugins-dir',
      config.pluginsDir ?? cfg.plugins_dir ?? join(dir, 'plugins'),
    ],
  }[action]
  const r = await run(
    await azimuthExecutable(),
    [...argv, '--json'],
    signal,
  )
  const result = parsed(r)
  return r.ok && result !== null
    ? { ok: true, transport: 'cli', result }
    : {
        ok: false,
        transport: 'cli',
        error: r.error ?? 'Expected JSON',
        next: 'Verify azimuthctl installation and the selected configuration.',
      }
}
