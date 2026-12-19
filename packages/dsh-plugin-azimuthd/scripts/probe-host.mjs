// Test-only host controls. Mounted only in an isolated DSH_HOME on loopback.
import { createRequire } from 'node:module'
import { join } from 'node:path'
import { writeFile, rename } from 'node:fs/promises'
import { randomUUID } from 'node:crypto'
import { EventIndex, Surface } from '../lib/surface.js'
import { apply as applyAzimuthd } from '../lib/index.js'
const host = createRequire(join(process.env.DSH_RUNTIME_ROOT, 'package.json'))
const { LlmAdapter, createAssistantMessage } = await import(host.resolve('@deepseek-ai/dsh-llm'))
export const inject = ['sessionController', 'workspaceController', 'webServer', 'webApp', 'connection', 'llm', 'sessions', 'sessionQuery', 'systemPrompt', 'tools', 'sandboxPolicy']
export function apply(ctx) {
  const requests = [], events = []
  let surface
  applyAzimuthd(ctx, { ...(process.env.PROBE_CORE_URL ? { attachSurface: true, apiUrl: process.env.PROBE_CORE_URL, surfaceTokenFile: process.env.PROBE_SURFACE_TOKEN } : {}), ...JSON.parse(process.env.PROBE_PLUGIN_CONFIG || '{}') })
  let cut, flushOnce = false
  function installFaults() {
    if (!surface) return
    const flush = surface.flush.bind(surface)
    surface.flush = async (state) => {
      if (flushOnce && surface.turns.get(state.session.id)?.ended) {
        flushOnce = false
        events.push({ check: 'terminal-flush-fault' })
        throw new Error('One-shot terminal flush failure')
      }
      if (cut === 'before-flush') process.kill(process.pid, 'SIGKILL')
      const result = await flush(state)
      if (cut === 'after-flush') process.kill(process.pid, 'SIGKILL')
      return result
    }
  }
  let gate, release, fail = false, stopSteer = false
  ctx.on('agent/turn-stopping', async ({ agent }) => {
    if (!stopSteer) return
    stopSteer = false
    events.push({ check: 'stopping-token', present: !!surface?.turns.get(agent.session.id)?.result?.task_token })
    agent.steer({ role: 'user', id: randomUUID(), source: { kind: 'user' }, content: [{ type: 'text', text: 'STOPPING_STEER' }] })
  })
  class Mock extends LlmAdapter {
    providerInfo(provider) { return { id: provider, name: 'Deterministic probe' } }
    async listModels() { return [{ provider: 'probe', id: 'probe-model', name: 'probe-model' }] }
    async *stream(options) {
      requests.push(JSON.parse(JSON.stringify(options, (key, value) => key === 'signal' ? undefined : value)))
      if (options.purpose !== 'session-title') {
        if (gate) await Promise.race([gate, new Promise((_, reject) => options.signal.addEventListener('abort', () => reject(options.signal.reason), { once: true }))])
        if (fail) { fail = false; throw new Error('Deterministic probe failure') }
      }
      yield { type: 'text-delta', index: 0, text: 'MOCK_REPLY' }
      yield { type: 'finish', reason: { kind: 'stop' } }
    }
  }
  ctx.llm.registerAdapter(['probe'], new Mock())
  ctx.on('session/event', (session, event) => events.push({ session: session.id, event }))
  ctx.webServer.register({ kind: 'exact', path: '/__azimuthd_probe', handler: async (req, res) => {
    try {
      let text = ''; for await (const chunk of req) text += chunk
      const body = text ? JSON.parse(text) : {}
      let result
      if (body.action === 'create') {
        const workspace = await ctx.workspaceController.create({ path: process.env.PROBE_WORKSPACE })
        result = await ctx.sessionController.create({ workspaceId: workspace.workspace.workspaceId })
        await ctx.sessionController.selectModel({ sessionId: result.sessionId, provider: 'probe', model: 'probe-model' })
      } else if (body.action === 'prompt') {
        result = await ctx.sessionController.prompt({ sessionId: body.sessionId, requestId: randomUUID(), mode: body.mode || 'queue', content: [{ type: 'text', text: body.text || 'hello' }] }, new AbortController().signal)
      } else if (body.action === 'display') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        const agent = found.agent || found
        agent.session.append('user/message', { role: 'user', id: 'azimuthd:outbox:probe:0', content: [{ type: 'text', text: body.text }], source: { kind: 'azimuthd-display', form: 'notice', summary: body.text } }, { surfaceOp: 'append' })
        result = { flushed: await ctx.sessions.flush(agent.session) }
      } else if (body.action === 'configure') {
        fail = body.fail || false
        stopSteer = body.stopSteer || false
        cut = body.cut
        if (body.flushOnce) flushOnce = true
        if (body.hold) gate = new Promise((resolve) => { release = resolve })
        if (body.release) { release?.(); gate = null }
        if (body.advance) { release?.(); gate = new Promise((resolve) => { release = resolve }) }
        result = { configured: true }
      } else if (body.action === 'steerNative') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        ;(found.agent || found).steer({ role: 'user', id: randomUUID(), source: { kind: 'user', principal: { kind: 'liveshare', subject: 'viewer' } }, content: [{ type: 'text', text: 'COLLABORATOR_STEER' }] })
        result = { queued: true }
      } else if (body.action === 'tool') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        const agent = found.agent || found
        const tool = ctx.tools.get(body.name, agent)
        if (!tool) throw new Error('tool_unavailable')
        result = await tool.execute(body.args || {}, { agent, callId: randomUUID(), signal: new AbortController().signal })
      } else if (body.action === 'toolStatus') {
        result = Object.fromEntries(['azimuth_watch', 'azimuth_send', 'azimuth_history', 'azimuth_preferences', 'azimuth_attach', 'azimuth_detach'].map((name) => [name, !!ctx.tools.get(name)]))
      } else if (body.action === 'taskAuthority') {
        const turn = surface.turns.get(body.sessionId)
        result = { available: !!turn?.result?.task_token, ...(body.includeToken ? { token: turn?.result?.task_token } : {}) }
      } else if (body.action === 'contender') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        const contender = new Surface(ctx, surface.config)
        try {
          await contender.attachAgent(found.agent || found)
          result = { attached: true }
        } catch (error) { result = { error: error.message } }
        finally { await contender.close() }
      } else if (body.action === 'cancel') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        ;(found.agent || found).cancel({ kind: 'user' })
        result = { cancelled: true }
      } else if (body.action === 'pulse') {
        await surface.pulse()
        surface.timer = null
        surface.schedulePulse()
        result = { renewed: true }
      } else if (body.action === 'pause') {
        clearTimeout(surface.timer)
        surface.timer = { paused: true }
        surface.streamAbort?.abort()
        result = { paused: true }
      } else if (body.action === 'wait') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        const agent = found.agent || found
        await agent.whenIdle()
        result = { flushed: await ctx.sessions.flush(agent.session) }
        if (surface) await surface.states.get(body.sessionId)?.serial
      } else if (body.action === 'attached') {
        const found = await ctx.sessionController.resolveAgent(body.sessionId)
        await surface.attach(found.agent || found)
        const state = surface.states.get(body.sessionId)
        result = { session_id: state.session_id, native_lock_path: state.native_lock_path }
      } else if (body.action === 'inspect') {
        const observation = await ctx.sessionQuery.observeSession(body.sessionId, { projectionMode: 'none' })
        try { result = { events: observation.events } } finally { observation[Symbol.dispose]() }
      } else if (body.action === 'seedHistory') {
        const state = surface.states.get(body.sessionId)
        for (let i = 0; i < body.count; i++) state.session.append('user/message', { role: 'user', id: 'history:' + i,
          source: { kind: 'history-probe', form: 'notice', summary: 'history' }, content: [{ type: 'text', text: 'historical display' }] }, { surfaceOp: 'append' })
        await surface.flush(state)
        const observation = await ctx.sessionQuery.observeSession(body.sessionId, { projectionMode: 'none' })
        const begin = performance.now()
        try { state.index = new EventIndex(observation.events) } finally { observation[Symbol.dispose]() }
        result = { events: state.index.seq + 1, cold_index_ms: performance.now() - begin }
      } else result = { requests, events, lastError: surface?.lastError, streaming: surface?.streaming, indexes: surface ? [...surface.states.values()].map((state) => ({ native: state.session.id, inbox: [...state.index.inbox.entries()] })) : [], turns: surface ? [...surface.turns.values()].map((turn) => ({ key: turn.nativeKey, ended: turn.ended, hasToken: !!turn.result?.task_token })) : [] }
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(result))
    } catch (error) { res.writeHead(500).end(JSON.stringify({ error: String(error), stack: error.stack })) }
  } })
  ctx.get('loader').await().then(async () => {
    surface = ctx.get('azimuthdSurface')
    installFaults()
    const url = ctx.webApp.getAdvertisedUrl()
    await writeFile(process.env.PROBE_READY_FILE + '.tmp', JSON.stringify({ advertised_url: url, authenticated_url: ctx.connection.authenticatedUrl(url) }), { mode: 0o600 })
    await rename(process.env.PROBE_READY_FILE + '.tmp', process.env.PROBE_READY_FILE)
  })
}
