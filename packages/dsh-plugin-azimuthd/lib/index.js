import { azimuthEnv } from './runtime.js'
import { randomUUID } from 'node:crypto'
import { origin, status } from './runtime.js'
import { setup } from './setup.js'
import { actions, control } from './control.js'
import { autoUpdate, validateUpdate } from './update.js'
import { mountSurface, surfaceTools, surfaceInstructions } from './surface-tools.js'

export const inject = ['tools', 'systemPrompt', 'sandboxPolicy']
const instructions =
  'For Azimuthd installation, Slack/QQ onboarding, diagnosis, Dreaming or control-plane requests, use cortex_status to inspect, cortex_setup to preview setup, and cortex_control for supported operations. Apply setup only for an explicit destination approved by the user. Publish events only when requested. Report tool results, not assumed success.'
const string = { type: 'string' },
  bool = { type: 'boolean' },
  list = (items) => ({ type: 'array', items })
const object = (properties, required = []) => ({
  type: 'object',
  properties,
  required,
  additionalProperties: false,
})
const definitions = [
  [
    'cortex_status',
    'Check Azimuthd CLI, API, configuration and current session.',
    object({}),
    status,
  ],
  [
    'cortex_setup',
    'Preview local Azimuthd onboarding. apply=true initializes an explicit new or empty dataDir and runs doctor.',
    object({
      dataDir: string,
      workspace: string,
      apply: bool,
      enableDreaming: bool,
      platforms: list({ type: 'string', enum: ['mock', 'slack', 'qq'] }),
      policyPacks: list(string),
    }),
    setup,
  ],
  [
    'cortex_control',
    'Inspect Azimuthd packs (optional id), Dreaming jobs (id for plan), plugins or event subscriptions, or publish a requested event.',
    object(
      {
        action: { type: 'string', enum: actions },
        id: string,
        event: object(
          {
            event_id: string,
            type: string,
            subject: string,
            payload: { type: 'object' },
            occurred_at: { type: 'number' },
          },
          ['event_id', 'type', 'subject', 'payload'],
        ),
      },
      ['action'],
    ),
    control,
  ],
]
function check(v, s, key) {
  const ok =
    s.type === 'object'
      ? v !== null && typeof v === 'object' && !Array.isArray(v)
      : s.type === 'array'
        ? Array.isArray(v)
        : typeof v === s.type
  if (!ok || (s.enum && !s.enum.includes(v))) throw Error('Invalid ' + key)
  if (s.items) v.forEach((x) => check(x, s.items, key))
  if (!s.properties) return
  for (const k of s.required ?? [])
    if (!Object.hasOwn(v, k)) throw Error('Missing ' + k)
  for (const [k, x] of Object.entries(v)) {
    if (!Object.hasOwn(s.properties, k))
      throw Error('Unknown ' + key + ' field: ' + k)
    check(x, s.properties[k], k)
  }
}
function critic(ctx) {
  const latest = new WeakMap(),
    prompted = new WeakMap()
  ctx.effect(() =>
    ctx.on('session/event', (session, e) => {
      if (e.type === 'assistant/message') {
        const { turn, message } = e.data
        latest.set(session, {
          turn,
          empty: !message.content.some(
            (b) => b.type !== 'text' || b.text.trim(),
          ),
        })
      }
    }),
  )
  ctx.effect(() =>
    ctx.on('agent/turn-stopping', ({ agent, turn, signal }) => {
      const last = latest.get(agent.session)
      if (
        signal.aborted ||
        last?.turn !== turn ||
        !last.empty ||
        prompted.get(agent.session) === turn
      )
        return
      prompted.set(agent.session, turn)
      agent.steer({
        role: 'user',
        id: randomUUID(),
        source: { kind: 'cortex-turn-critic' },
        content: [
          {
            type: 'text',
            text: 'Your reply was empty. Give the user the observed result or explain what prevented completion.',
          },
        ],
      })
    }),
  )
}
export function apply(ctx, config = {}) {
  check(
    config,
    object({
      apiUrl: string,
      enableTurnCritic: bool,
      pluginsDir: string,
      pluginPolicy: string,
      controllerId: string,
      accessTier: {
        type: 'string',
        enum: ['public', 'semi_public', 'private'],
      },
      dreamConfig: string,
      autoUpdate: bool,
      autoUpdateIntervalHours: { type: 'number' },
      autoUpdateScope: { type: 'string', enum: ['stable', 'minor', 'patch'] },
      autoUpdateProfile: string,
      npmRegistryUrl: string,
      attachSurface: bool,
      attachMode: { type: 'string', enum: ['auto', 'manual'] },
      surfaceName: string,
      surfaceTokenFile: string,
      injectContext: bool,
    }),
    'configuration',
  )
  validateUpdate(config)
  if (config.apiUrl !== undefined) origin(config.apiUrl)
  if (
    (config.accessTier && config.accessTier !== 'private') ||
    azimuthEnv('PUBLIC_SESSION') === '1' ||
    azimuthEnv('SEMI_PUBLIC_SESSION') === '1' ||
    azimuthEnv('BRIDGE_SESSION') === '1' ||
    azimuthEnv('BRIDGED_SESSION') === '1' ||
    azimuthEnv('PLUGIN_WORKSPACE')
  )
    return
  let surface
  if (config.attachSurface) ctx.inject(['sessions', 'sessionQuery', 'systemPrompt'], (scope) => {
    surface = mountSurface(scope, config)
  })
  if (config.autoUpdate === true) ctx.effect(() => {
    let stopped = false, timer
    const check = async () => {
      const result = await autoUpdate(config).catch(() => ({}))
      if (!stopped && result.status !== 'disabled') {
        timer = setTimeout(check, result.retryAfterMs ?? (config.autoUpdateIntervalHours ?? 24) * 3600_000)
        timer.unref()
      }
    }
    void check()
    return () => { stopped = true; clearTimeout(timer) }
  })
  ctx.effect(() =>
    ctx.systemPrompt.section({
      name: 'azimuthd',
      order: 100,
      text: instructions + (config.attachSurface ? '\n\n' + surfaceInstructions : ''),
      interpolate: false,
    }),
  )
  for (const [name, description, parameters, impl] of [...definitions, ...(config.attachSurface ? surfaceTools(() => surface, object, string, bool, list) : [])])
    ctx.effect(() =>
      ctx.tools.register({
        name,
        description,
        parameters,
        output: {
          schema: { type: 'object' },
          render: (_, value) => [{ type: 'text', text: JSON.stringify(value) }],
        },
        async execute(args, exec) {
          check(args, parameters, 'arguments')
          const mode = ctx.sandboxPolicy.resolve(
            exec.agent ? { session: exec.agent.session } : {},
          ).mode
          if (mode !== 'danger-full-access') {
            const approval = ctx.get('approval')
            if (
              !exec.agent ||
              !approval ||
              (await approval.request({
                agent: exec.agent,
                toolName: name,
                callId: exec.callId,
                signal: exec.signal,
                reason:
                  'Access host Azimuthd using ' +
                  name +
                  ' ' +
                  JSON.stringify(args),
              })) !== 'allowed-once'
            )
              throw Error('Host Azimuthd access was not approved.')
          }
          exec.signal.throwIfAborted()
          return impl(config, args, exec.signal, exec)
        },
      }),
    )
  if (config.enableTurnCritic) critic(ctx)
}
