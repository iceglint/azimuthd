import { azimuthEnv } from './runtime.js'
import { randomUUID } from 'node:crypto'
import { spawn } from 'node:child_process'
import { open, mkdir } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import { base, defaultDir, fetchTask } from './runtime.js'
import { nativeContent, nativeParts } from './surface-content.js'

const inboxPrefix = 'azimuthd:inbox:'
const outboxPrefix = 'azimuthd:outbox:'

export function inputPrincipal(messages) {
  const foreign = messages.find((message) => message.source?.principal !== undefined)
  if (foreign) return { kind: 'collaborator', subject: JSON.stringify(foreign.source.principal) || 'external' }
  if (messages.length && messages.every((message) => ['user', 'retry'].includes(message.source?.kind))) return { kind: 'owner' }
  return { kind: 'unverified' }
}

export class EventIndex {
  constructor(events = []) {
    this.inbox = new Map()
    this.outbox = new Map()
    this.turns = new Map()
    this.consumed = new Map()
    this.assistant = new Map()
    this.messages = new Map()
    this.lastTurn = 0
    this.seq = -1
    for (const event of events) this.observe(event)
  }

  observe(event) {
    if (event.seq <= this.seq) return
    this.seq = event.seq
    if (event.type === 'agent/inbox/spliced') {
      for (const message of event.data.inserted) {
        if (message.id.startsWith(inboxPrefix)) this.inbox.set(message.id.slice(inboxPrefix.length), { seq: event.seq, state: 'enqueued' })
      }
    }
    if (event.type === 'user/message' && event.data.id.startsWith(inboxPrefix)) {
      const id = event.data.id.slice(inboxPrefix.length)
      this.inbox.set(id, { seq: event.seq, state: 'claimed', turn: this.lastTurn })
      if (!this.consumed.has(this.lastTurn)) this.consumed.set(this.lastTurn, new Set())
      this.consumed.get(this.lastTurn).add(id)
    }
    if (event.type === 'user/message') {
      if (!this.messages.has(this.lastTurn)) this.messages.set(this.lastTurn, [])
      if (!event.data.id.startsWith(outboxPrefix)) this.messages.get(this.lastTurn).push(event.data)
    }
    if (event.type === 'assistant/message') {
      const text = event.data.message.content.filter((part) => part.type === 'text').map((part) => part.text).join('\n')
      this.assistant.set(event.data.turn, [this.assistant.get(event.data.turn), text].filter(Boolean).join('\n\n'))
    }
    if (event.type === 'user/message' && event.data.id.startsWith(outboxPrefix)) {
      this.outbox.set(event.data.id.slice(outboxPrefix.length), { seq: event.seq })
    }
    if (event.type === 'assistant/message' && event.data.message.id.startsWith(outboxPrefix)) {
      this.outbox.set(event.data.message.id.slice(outboxPrefix.length), { seq: event.seq })
    }
    if (event.type === 'turn/start') this.lastTurn = event.data.turn
    if (event.type === 'turn/end') {
      this.turns.set(event.data.turn, { seq: event.seq, reason: event.data.reason })
      for (const id of this.consumed.get(event.data.turn) || []) this.inbox.get(id).state = 'settled'
    }
  }
}

export async function nativeLock(path) {
  await mkdir(dirname(path), { recursive: true })
  const child = spawn('flock', ['--no-fork', '--exclusive', '--nonblock', path, process.execPath, '-e', 'process.stdout.write("locked\\n"); process.stdin.resume()'], { stdio: ['pipe', 'pipe', 'ignore'] })
  await new Promise((resolve, reject) => {
    child.once('error', reject)
    child.once('exit', () => reject(new Error('native_session_busy')))
    child.stdout.once('data', () => resolve())
  })
  return () => child.stdin.end()
}

export class Surface {
  constructor(ctx, config = {}) {
    this.ctx = ctx
    this.config = config
    this.url = base(config)
    const url = new URL(this.url)
    if (!['127.0.0.1', '[::1]', 'localhost'].includes(url.hostname)) throw new Error('Surface API requires loopback')
    this.name = config.surfaceName || 'dsh-web'
    this.path = '/v1/surfaces/' + encodeURIComponent(this.name)
    this.instance = randomUUID()
    this.states = new Map()
    this.turns = new Map()
    this.pending = new Map()
    this.detached = new Set()
    this.stopped = false
  }

  async request(path, body, { signal, taskToken, method, stream = false } = {}) {
    const tokenFile = this.config.surfaceTokenFile || azimuthEnv('SURFACE_TOKEN_FILE') || join(defaultDir(), 'surface.token')
    if (!tokenFile) throw new Error('surface credential unavailable')
    const file = await open(tokenFile, 'r')
    let credential
    try {
      const stat = await file.stat()
      if (!stat.isFile() || (stat.mode & 0o777) !== 0o600 || (process.getuid && stat.uid !== process.getuid())) throw new Error('surface credential requires owner-only 0600 permissions')
      credential = (await file.readFile('utf8')).trim()
    } finally { await file.close() }
    if (!credential) throw new Error('surface credential unavailable')
    const response = await fetchTask(this.url, path, {
      method: method || (body === undefined ? 'GET' : 'POST'),
      headers: { 'X-Azimuth-Surface': credential, ...(taskToken ? { 'X-Azimuth-Task': taskToken } : {}), ...(body !== undefined ? { 'content-type': 'application/json' } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
      redirect: 'error',
      signal: AbortSignal.any([...(stream ? [] : [AbortSignal.timeout(5000)]), ...(signal ? [signal] : [])]),
    })
    if (!response.ok) {
      const data = await response.json().catch(() => ({}))
      const error = new Error(data.detail?.code || 'surface_request_failed')
      error.status = response.status
      throw error
    }
    return response
  }

  async post(path, body, options) {
    return (await this.request(this.path + path, { surface_instance_id: this.instance, ...body }, options)).json()
  }

  async attach(agent) {
    if (this.states.has(agent.session.id)) {
      const state = this.states.get(agent.session.id)
      state.agent = agent
      state.session = agent.session
      return state
    }
    if (this.pending.has(agent.session.id)) return this.pending.get(agent.session.id)
    const pending = this.attachAgent(agent)
    this.pending.set(agent.session.id, pending)
    try { return await pending } finally { this.pending.delete(agent.session.id) }
  }

  async restoreSessions() {
    const controller = this.ctx.get('sessionController')
    if (!controller) return
    const response = await this.request(this.path + '/sessions')
    for (const nativeId of (await response.json()).native_session_ids) {
      if (this.stopped || this.detached.has(nativeId) || this.states.has(nativeId)) continue
      try {
        const found = await controller.resolveAgent(nativeId)
        if (!found.error) await this.attach(found.agent || found)
      } catch { /* Another live writer or an unavailable local session. */ }
    }
  }

  async attachAgent(agent) {
    const session = agent.session
    const identity = { harness: 'dsh', native_session_id: session.id, workspace: session.header.cwd || process.cwd() }
    const lock = await this.post('/lock-path', identity)
    const release = await nativeLock(lock.native_lock_path)
    try {
      const lease = await this.post('/attach', identity)
      const observation = await this.ctx.sessionQuery.observeSession(session.id, { projectionMode: 'none' })
      let index
      try { index = new EventIndex(observation.events) } finally { observation[Symbol.dispose]() }
      const state = { ...lease, session, agent, index, release, serial: Promise.resolve(), persistentSeq: -1, settled: new Map(), pendingEnds: new Map() }
      this.states.set(session.id, state)
      await this.reconcileState(state)
      this.schedulePulse()
      void this.stream()
      return state
    } catch (error) { this.states.delete(session.id); release(); throw error }
  }

  identity(state) { return { lease_token: state.lease_token } }

  async reconcileState(state) {
    const turn = this.turns.get(state.session.id)
    const summary = state.active_turn_summary
    for (const pending of state.pendingEnds?.values() || []) await this.persistEnd(state, pending)
    if (summary) {
      const nativeTurn = Number(summary.native_turn_key.slice(state.session.id.length + 1))
      const terminal = state.index.turns.get(nativeTurn)
      if (terminal) {
        await this.flush(state)
        const kind = terminal.reason?.kind
        state.settled.set(summary.native_turn_key, { native_turn_key: summary.native_turn_key,
          outcome: kind === 'completed' || kind === 'max-tokens' ? 'completed' : kind === 'aborted' ? 'interrupted' : 'failed',
          consumed_inbox_ids: [...(state.index.consumed.get(nativeTurn) || [])], assistant_text: state.index.assistant.get(nativeTurn) || '' })
      }
    }
    // Only Core's active summary or a successful begin establishes that a
    // locally completed turn exists in Core. Local-only turns need no replay.
    const settled = [...state.settled.values()].filter((entry) =>
      entry.native_turn_key === summary?.native_turn_key ||
      (entry.native_turn_key === turn?.nativeKey && turn?.result) ||
      state.pendingEnds?.get(entry.native_turn_key)?.result)
    const nativeMessages = [...(turn?.pendingClaims?.values() || [])]
    const inboxIds = [...(turn?.pendingInbox || [])]
    const response = await this.post('/reconcile', { sessions: [{ native_session_id: state.session.id, ...this.identity(state),
      ...(!turn?.ended && turn ? { live_turn_key: turn.nativeKey, native_messages: nativeMessages, inbox_ids: inboxIds } : {}), settled_turns: settled }] })
    const recovered = response.sessions[0]
    if (!turn?.ended && turn && recovered?.task_token) {
      turn.result = { ...turn.result, turn_id: recovered.turn_id, task_token: recovered.task_token,
        static_sections: turn.result?.static_sections || [], runtime_context: turn.result?.runtime_context || [] }
      for (const message of nativeMessages) { turn.pendingClaims.delete(message.id); turn.locals.add(message.id) }
      for (const id of inboxIds) { turn.pendingInbox.delete(id); turn.claimed.add(id) }
    }
    for (const entry of settled) { state.settled.delete(entry.native_turn_key); state.pendingEnds?.delete(entry.native_turn_key) }
    for (const [key, pending] of state.pendingEnds || []) if (!pending.result && !recovered?.uncertain) state.pendingEnds.delete(key)
    if (!summary && !recovered?.uncertain) state.settled.clear()
  }

  serial(state, operation) {
    const result = state.serial.then(operation)
    state.serial = result.catch(() => {})
    return result
  }

  async flush(state) {
    const seq = state.session.seq - 1
    if (!await this.ctx.sessions.flush(state.session)) throw new Error('native persistence unavailable')
    const persistence = this.ctx.get('sessionPersistence')
    if (!persistence) throw new Error('native persistence unavailable')
    const handle = await persistence.open(state.session.id, 'read')
    try {
      if (seq >= 0 && (await handle.read(seq, 1)).events[0]?.seq !== seq) throw new Error('native durable prefix missing')
    } finally { await handle.close() }
    state.persistentSeq = Math.max(state.persistentSeq, seq)
    return state.persistentSeq
  }

  async persistEnd(state, turn) {
    await this.flush(state)
    await turn.begin
    const terminal = state.index.turns.get(turn.nativeTurn)
    const kind = terminal.reason?.kind
    const evidence = { native_turn_key: turn.nativeKey,
      outcome: kind === 'completed' || kind === 'max-tokens' ? 'completed' : kind === 'aborted' ? 'interrupted' : 'failed',
      consumed_inbox_ids: [...turn.consumed], assistant_text: state.index.assistant.get(turn.nativeTurn) || '',
      native_messages: [...turn.pendingClaims.values()], inbox_ids: [...turn.pendingInbox],
      ...(terminal.reason?.error ? { error: terminal.reason.error } : {}) }
    state.settled.set(turn.nativeKey, evidence)
    return evidence
  }

  startTurn(state, event) {
    const agent = state.agent
    const messages = event.messages || [...agent.inbox.nextStep, ...agent.inbox.nextTurn.slice(0, 1)]
    const local = messages.filter((message) => !message.id.startsWith(inboxPrefix))
    const turn = { nativeKey: `${state.session.id}:${event.data.turn}`, nativeTurn: event.data.turn, locals: new Set(local.map((message) => message.id)), claimed: new Set(), pendingClaims: new Map(), pendingInbox: new Set(), consumed: new Set(), abort: new AbortController(), ended: false, result: null }
    const inboxIds = messages.filter((message) => message.id.startsWith(inboxPrefix)).map((message) => message.id.slice(inboxPrefix.length))
    this.turns.set(state.session.id, turn)
    turn.begin = this.serial(state, () => this.post('/turns/begin', {
      ...this.identity(state), native_turn_key: turn.nativeKey,
      native_input: local.flatMap((message) => nativeParts(this.ctx, message.content)),
      input_principal: inputPrincipal(local), claimed_inbox_ids: inboxIds,
    }, { signal: turn.abort.signal })).then((result) => {
      turn.result = result
      for (const id of inboxIds) turn.claimed.add(id)
      return result
    }).catch(() => { turn.result = null; return null })
  }

  observe(session, event) {
    const state = this.states.get(session.id)
    if (!state) return
    state.index.observe(event)
    if (event.type === 'turn/start' && !state.detachRequested) this.startTurn(state, event)
    const turn = this.turns.get(session.id)
    if (event.type === 'user/message' && turn && event.data.id.startsWith(inboxPrefix)) turn.consumed.add(event.data.id.slice(inboxPrefix.length))
    if (event.type === 'turn/end' && turn?.nativeTurn === event.data.turn) {
      turn.ended = true
      state.pendingEnds.set(turn.nativeKey, turn)
      // This post-commit observer is followed by the awaited durability barrier.
      void this.serial(state, async () => {
        const evidence = await this.persistEnd(state, turn)
        if (turn.result) {
          await this.post(`/turns/${turn.result.turn_id}/end`, { ...this.identity(state), ...evidence })
          state.settled.delete(turn.nativeKey)
          turn.result = null
        }
        state.pendingEnds.delete(turn.nativeKey)
        if (state.detachRequested) await this.detach(state.agent)
      }).catch(() => { if (turn.result) turn.result.task_token = null })
    }
  }

  async assemble(assembly, context, next) {
    const turn = this.turns.get(context.agent?.session.id)
    const plan = await turn?.begin
    if (plan && !turn.ended && this.turns.get(context.agent?.session.id) === turn && this.config.injectContext !== false) {
      assembly.sections.push(...plan.static_sections.map((section) => ({ name: 'azimuthd:' + section.id, text: section.text, interpolate: false })))
      assembly.contexts = assembly.contexts.filter((section) => section.name !== 'azimuthd:runtime')
      assembly.contexts.push({ name: 'azimuthd:runtime', text: this.runtimeContext(context), interpolate: false })
    }
    return next()
  }

  runtimeContext(context) {
    const turn = this.turns.get(context.agent?.session.id)
    if (this.config.injectContext === false || turn?.ended) return ''
    return turn?.result?.runtime_context.map((section) => section.text).join('\n\n') || ''
  }

  async claim(agent, messages) {
    const state = this.states.get(agent.session.id)
    const turn = this.turns.get(agent.session.id)
    if (!state || !turn || turn.ended) return
    turn.pendingClaims ||= new Map()
    turn.pendingInbox ||= new Set()
    for (const message of messages) {
      if (message.id.startsWith(inboxPrefix)) {
        const id = message.id.slice(inboxPrefix.length)
        if (!turn.claimed.has(id)) turn.pendingInbox.add(id)
      } else if (!turn.locals.has(message.id)) {
        const parts = nativeParts(this.ctx, message.content)
        if (parts.length) turn.pendingClaims.set(message.id, { id: message.id, parts, input_principal: inputPrincipal([message]) })
      }
    }
    const result = await turn?.begin
    if (!state || !result || turn.ended) return
    if (turn.pendingInbox.size || turn.pendingClaims.size) await this.serial(state, async () => {
      if (turn.ended || this.turns.get(agent.session.id) !== turn || !turn.result) return
      const ids = [...turn.pendingInbox]
      const local = [...turn.pendingClaims.values()]
      try {
        const claimed = await this.post(`/turns/${result.turn_id}/claim`, { ...this.identity(state), inbox_ids: ids,
          native_messages: local })
        if (claimed.task_token) turn.result.task_token = claimed.task_token
        for (const id of ids) { turn.claimed.add(id); turn.pendingInbox.delete(id) }
        for (const message of local) { turn.locals.add(message.id); turn.pendingClaims.delete(message.id) }
      } catch { turn.result.task_token = null }
    })
  }

  async receive(kind, data) {
    let state = this.states.get(data.native_session_id)
    if (this.detached.has(data.native_session_id)) return
    if (!state?.agent) {
      const controller = this.ctx.get('sessionController')
      if (!controller) throw new Error('cold native session resolver unavailable')
      const found = await controller.resolveAgent(data.native_session_id)
      if (found.error) throw found.error
      state = await this.attach(found.agent || found)
    }
    return this.serial(state, async () => {
      if (kind === 'outbox_delivery') {
        const key = `${data.delivery_id}:${data.ordinal}`
        if (!state.index.outbox.has(key)) {
          const text = data.part.text || data.part.name || data.part.kind
          const content = await nativeContent(this.ctx, [data.part])
          state.session.append('user/message', {
            role: 'user', id: outboxPrefix + key,
            source: { kind: 'azimuthd-display', form: 'notice', summary: text },
            content,
          }, { surfaceOp: 'append' })
        }
        await this.flush(state)
        const seq = state.index.outbox.get(key)?.seq
        if (seq === undefined || seq > state.persistentSeq) throw new Error('native display persistence missing')
        return this.post(`/outbox/${encodeURIComponent(data.delivery_id)}/parts/${data.ordinal}/ack`, { ...this.identity(state), confirmed: true, receipt: { native_session_id: state.session.id, event_seq: seq } })
      }
      if (kind !== 'inbox_wakeup') return
      const item = data.item
      const previous = state.index.inbox.get(item.item_id)
      if (previous?.state === 'settled') {
        await this.flush(state)
        return this.post('/reconcile', { sessions: [{ native_session_id: state.session.id, ...this.identity(state), settled_inbox_ids: [item.item_id] }] })
      }
      if (previous) return
      const content = await nativeContent(this.ctx, item.parts)
      const source = { kind: 'azimuthd-inbox', form: 'relay' }
      if (item.source_context?.actor_role !== 'owner') source.principal = { kind: 'surface-input', subject: item.actor || 'unverified' }
      const message = { role: 'user', id: inboxPrefix + item.item_id, source, content }
      if (item.mode === 'steer') state.agent.steer(message)
      else state.agent.followup(message)
      await this.flush(state)
    })
  }

  async task(agent, path, body, options = {}) {
    const state = this.states.get(agent?.session.id)
    const turn = this.turns.get(agent?.session.id)
    await turn?.begin
    if (!state) throw new Error('No active Azimuthd task authority')
    return this.serial(state, async () => {
      if (this.stopped || this.turns.get(agent.session.id) !== turn || turn?.ended || turn?.pendingClaims?.size || turn?.pendingInbox?.size || !turn?.result?.task_token || state.expires * 1000 <= Date.now()) throw new Error('No active Azimuthd task authority')
      try {
        return await (await this.request('/v1' + path, body, { ...options, taskToken: turn.result.task_token })).json()
      } catch (error) {
        if (!error.status || [401, 403, 410, 503].includes(error.status)) turn.result.task_token = null
        throw error
      }
    })
  }

  async attachCurrent(agent) {
    this.detached.delete(agent.session.id)
    const state = await this.attach(agent)
    state.detachRequested = false
    if (agent.status === 'running' && !this.turns.has(agent.session.id)) {
      const original = state.index.messages.get(state.index.lastTurn) || []
      const messages = original.length ? original : [...agent.inbox.nextStep, ...agent.inbox.nextTurn.slice(0, 1)]
      this.startTurn(state, { data: { turn: state.index.lastTurn }, messages })
      await this.turns.get(agent.session.id).begin
    }
    return { attached: true, session_id: state.session_id }
  }

  async detach(agent) {
    const state = this.states.get(agent.session.id)
    this.detached.add(agent.session.id)
    if (!state) return { detached: true }
    const turn = this.turns.get(agent.session.id)
    if (turn && !turn.ended) {
      state.detachRequested = true
      return { detached: false, pending: 'native_turn_end' }
    }
    await this.flush(state)
    await this.post('/detach', this.identity(state))
    this.states.delete(agent.session.id)
    this.turns.delete(agent.session.id)
    state.release()
    return { detached: true }
  }

  async stream() {
    if (this.streaming || this.stopped || !this.states.size) return
    this.streaming = true
    let delay = 250
    try {
      while (!this.stopped) {
        try {
          this.streamAbort = new AbortController()
          const response = await this.request(this.path + '/stream?surface_instance_id=' + encodeURIComponent(this.instance), undefined, { stream: true, signal: this.streamAbort.signal })
          delay = 250
          let buffer = '', kind = ''
          for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
            buffer += chunk
            let end
            while ((end = buffer.indexOf('\n\n')) >= 0) {
              const frame = buffer.slice(0, end)
              buffer = buffer.slice(end + 2)
              let data = ''
              for (const line of frame.split('\n')) {
                if (line.startsWith('event:')) kind = line.slice(6).trim()
                if (line.startsWith('data:')) data += line.slice(5).trimStart()
              }
              if (data) await this.receive(kind, JSON.parse(data))
            }
          }
        } catch (error) {
          this.lastError = error.message
          for (const turn of this.turns.values()) if (turn.result) turn.result.task_token = null
        }
        if (!this.stopped) await new Promise((resolve) => { this.retryTimer = setTimeout(resolve, delay) })
        delay = Math.min(delay * 2, 5000)
      }
    } finally { this.streaming = false }
  }

  schedulePulse() {
    if (this.timer || this.stopped) return
    const expires = Math.min(...[...this.states.values()].map((state) => state.expires))
    const delay = Math.max(100, Math.min(10_000, (expires * 1000 - Date.now()) / 3))
    this.timer = setTimeout(async () => {
      this.timer = null
      try { await this.pulse() } catch {
        for (const turn of this.turns.values()) if (turn.result) turn.result.task_token = null
      }
      this.schedulePulse()
    }, delay)
    this.timer.unref()
  }

  async pulse() {
    const states = [...this.states.values()]
    const active = [...this.turns.values()].filter((turn) => !turn.ended && turn.result)
    let reconnect = false
    try {
      const result = await this.post('/heartbeat', { lease_tokens: states.map((state) => state.lease_token), active_turn_ids: active.map((turn) => turn.result.turn_id) })
      for (const state of states) state.expires = result.expires
      if (states.every((state) => {
        const turn = this.turns.get(state.session.id)
        return !state.settled.size && !state.pendingEnds?.size && !turn?.pendingClaims?.size && !turn?.pendingInbox?.size && (!turn || turn.ended || turn.result?.task_token)
      })) return
    } catch {
      reconnect = true
      for (const turn of active) turn.result.task_token = null
    }
    for (const state of states) {
      await this.serial(state, async () => {
        const turn = this.turns.get(state.session.id)
        if (!reconnect && !state.settled.size && !state.pendingEnds?.size && !turn?.pendingClaims?.size && !turn?.pendingInbox?.size && (!turn || turn.ended || turn.result?.task_token)) return
        const lease = await this.post('/attach', { harness: 'dsh', native_session_id: state.session.id, workspace: state.session.header.cwd || process.cwd() })
        Object.assign(state, lease)
        await this.reconcileState(state)
        if (state.detachRequested && turn?.ended) await this.detach(state.agent)
      })
    }
  }

  async close() {
    this.stopped = true
    this.streamAbort?.abort()
    clearTimeout(this.timer)
    clearTimeout(this.retryTimer)
    for (const state of this.states.values()) {
      await state.agent?.whenIdle()
      await state.serial
      await this.post('/detach', this.identity(state)).catch(() => {})
      state.release()
    }
  }
}
