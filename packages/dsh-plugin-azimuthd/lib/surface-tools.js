import { Surface } from './surface.js'
import { publishWebRuntime } from './web-runtime.js'

export const surfaceInstructions = `This DSH session can attach to Azimuthd with azimuth_attach and detach with azimuth_detach.
Attached sessions receive fresh Profile Preferences, policy packs and cross-session context from Core at each native turn's first prompt assembly. Keep DSH persona, dsh-doc and local development tools.
Use azimuth_send for authorized cross-session collaboration or display-only delivery. Use azimuth_history for Core-retained conversation history, azimuth_preferences for the owner's configured preferences, and azimuth_watch for durable cross-session or offline-recoverable reminders.
For a single reminder choose exactly one scheduler, azimuth_watch or DSH dsh-tool-schedule. Do not register the same reminder with both.
Collaboration tools require this native turn's current task authority. If Core is unavailable continue local DSH work and report unavailable collaboration. Never reuse credentials from earlier turns. Web authentication URLs and browser cookies are personal owner credentials. Keep them out of prompts, messages and logs.`

export function mountSurface(ctx, config) {
  const surface = new Surface(ctx, config)
  ctx.provide('azimuthdSurface', surface)
  ctx.on('agent/created', async ({ agent }) => {
    if (config.attachMode === 'manual' || surface.detached.has(agent.session.id)) return
    try { await surface.attach(agent) } catch (error) {
      // A positive writer conflict must prevent native execution. Connectivity
      // failures leave the existing local DSH conversation usable.
      if (error.message === 'native_session_busy') throw error
      surface.lastError = error.message
    }
  })
  ctx.on('session/event', (session, event) => surface.observe(session, event))
  ctx.on('agent/disposed', ({ agent }) => {
    const state = surface.states.get(agent.session.id)
    if (state) { state.agent = null; void surface.serial(state, () => surface.flush(state)).catch(() => {}) }
  })
  ctx.on('system-prompt/assemble', async (assembly, context, next) => {
    const agent = context.agent
    if (agent && config.attachMode !== 'manual' && !surface.detached.has(agent.session.id) && !surface.states.has(agent.session.id)) {
      try {
        await surface.attachCurrent(agent)
      } catch (error) {
        if (error.message === 'native_session_busy') throw error
        surface.lastError = error.message
      }
    }
    return surface.assemble(assembly, context, next)
  })
  ctx.on('agent/pre-step', async ({ agent, messages }, next) => {
    await surface.claim(agent, messages)
    return next()
  })
  ctx.effect(() => ctx.systemPrompt.context({ name: 'azimuthd:runtime', order: 100,
    text: (context) => surface.runtimeContext(context), interpolate: false, required: true }))
  let cleanupRuntime = () => {}, disposed = false, restoreTimer
  ctx.get('loader')?.await().then(async () => {
    try {
      const cleanup = await publishWebRuntime(ctx, surface.instance)
      if (disposed) await cleanup()
      else cleanupRuntime = cleanup
    } catch { surface.lastError = 'web_runtime_unavailable' }
    if (config.attachMode !== 'manual') {
      const restore = async () => {
        if (disposed) return
        await surface.restoreSessions().catch(() => {})
        if (!disposed) { restoreTimer = setTimeout(restore, 5000); restoreTimer.unref() }
      }
      await restore()
    }
  })
  ctx.effect(() => async () => {
    disposed = true
    clearTimeout(restoreTimer)
    await cleanupRuntime()
    await surface.close()
  })
  return surface
}

export function surfaceTools(getSurface, object, string, bool, list) {
  const target = object({ platform: string, channel: string, thread: string }, ['platform', 'channel'])
  const part = object({ kind: { type: 'string', enum: ['text', 'markdown', 'file', 'image', 'audio', 'diff'] }, text: string, path: string, name: string, media_type: string,
    files: list({ type: 'object' }) }, ['kind'])
  const task = (exec, path, body, options) => {
    const surface = getSurface()
    if (!surface) throw new Error('Azimuthd Surface services unavailable')
    return surface.task(exec.agent, path, body, { ...options, signal: exec.signal })
  }
  return [
    ['azimuth_attach', 'Attach this native DSH session to Azimuthd.', object({}), async (_cfg, _args, _signal, exec) => {
      const surface = getSurface()
      if (!surface || !exec.agent) throw new Error('Native Surface unavailable')
      return surface.attachCurrent(exec.agent)
    }],
    ['azimuth_detach', 'Detach this session after its durable native turn ends.', object({}), async (_cfg, _args, _signal, exec) => {
      const surface = getSurface()
      if (!surface || !exec.agent) throw new Error('Native Surface unavailable')
      return surface.detach(exec.agent)
    }],
    ['azimuth_send', 'Send an authorized display or C2C message. Retain request_key for retries and check the returned delivery status.',
      object({ request_key: string, parts: list(part), target, mode: { type: 'string', enum: ['display', 'c2c'] }, destination: { type: 'string', enum: ['existing', 'new_thread'] }, title: string, model: string, harness: string }, ['request_key', 'parts']),
      (_cfg, args, _signal, exec) => task(exec, '/send', args)],
    ['azimuth_history', 'Read authorized Core-retained history. Earlier local-only DSH history remains available through native session query tools.',
      object({ session_id: string, cursor: string, query: string, human_only: bool, limit: { type: 'number' } }),
      (_cfg, args, _signal, exec) => task(exec, '/history?' + new URLSearchParams(Object.entries(args).map(([key, value]) => [key, String(value)])))],
    ['azimuth_preferences', 'Read or edit the owner’s configured preference store, using current-turn host identity.',
      object({ action: { type: 'string', enum: ['list', 'show', 'history', 'set', 'remove', 'rollback'] }, query: string, scope: string, key: string, text: string, layer: string, target: string, why: string, to: { type: 'number' }, limit: { type: 'number' } }),
      (_cfg, args, _signal, exec) => task(exec, '/preferences', args)],
    ['azimuth_watch', 'List, create or cancel a durable Core wakeup. Use only one scheduler for each reminder.',
      object({ action: { type: 'string', enum: ['list', 'add', 'cancel'] }, request_key: string, kind: { type: 'string', enum: ['timer', 'child', 'unit'] }, spec: { type: 'object' }, session_id: string }, ['action']),
      (_cfg, args, _signal, exec) => {
        if (args.action === 'list') return task(exec, '/wakeups' + (args.session_id ? '?session_id=' + encodeURIComponent(args.session_id) : ''))
        if (!args.request_key) throw new Error('Supply request_key')
        if (args.action === 'cancel') return task(exec, '/wakeups/' + encodeURIComponent(args.request_key), undefined, { method: 'DELETE' })
        const { action, ...body } = args
        return task(exec, '/wakeups', body)
      }],
  ]
}
