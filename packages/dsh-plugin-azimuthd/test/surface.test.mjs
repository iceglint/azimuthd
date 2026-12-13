import test from 'node:test'
import assert from 'node:assert/strict'
import { performance } from 'node:perf_hooks'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { EventIndex, Surface, inputPrincipal } from '../lib/surface.js'

test('host principal mapping treats every explicit principal as collaborator', () => {
  assert.deepEqual(inputPrincipal([{ source: { kind: 'user' } }]), { kind: 'owner' })
  for (const principal of [null, {}, { kind: 'liveshare', subject: 'owner' }]) {
    assert.equal(inputPrincipal([{ source: { kind: 'user' } }, { source: { kind: 'user', principal } }]).kind, 'collaborator')
  }
  assert.equal(inputPrincipal([{ source: { kind: 'scheduled' } }]).kind, 'unverified')
})

test('one cold index handles long history and 1/32 stable keys without rescanning', () => {
  const events = Array.from({ length: 100_000 }, (_, seq) => ({ seq, type: 'irrelevant', data: {} }))
  for (let i = 0; i < 32; i++) {
    events.push({ seq: events.length, type: 'user/message', data: { id: `azimuthd:outbox:key:${i}` } })
  }
  const started = performance.now()
  const index = new EventIndex(events)
  const coldMs = performance.now() - started
  const measurements = []
  for (const count of [1, 32]) {
    const hot = performance.now()
    for (let i = 0; i < count; i++) assert(index.outbox.has(`key:${i}`))
    measurements.push({ count, hotMs: performance.now() - hot })
  }
  assert.equal(index.outbox.size, 32)
  console.log(JSON.stringify({ events: events.length, coldMs, measurements }))
})

test('concurrent stable display keys append once and ACK only verified durable prefixes', async () => {
  const events = []
  let durable = [], allowFlush = false
  const ctx = {
    sessions: { flush: async () => { if (!allowFlush) throw new Error('cut before flush'); durable = [...events]; return true } },
    get: () => ({ open: async () => ({ read: async (seq) => ({ events: durable.slice(seq, seq + 1) }), close: async () => {} }) }),
  }
  const surface = new Surface(ctx)
  const state = { session: { id: 'native', seq: 0, append(type, data) {
    const event = { type, data, seq: this.seq++ }; events.push(event); state.index.observe(event)
  } }, agent: {}, index: new EventIndex(), serial: Promise.resolve(), persistentSeq: -1, lease_token: 'lease' }
  surface.states.set('native', state)
  const acknowledgements = []
  let allowAck = false
  surface.post = async (path, body) => {
    assert(allowFlush && durable.length)
    if (!allowAck) throw new Error('cut after flush')
    acknowledgements.push({ path, body })
    return {}
  }
  const item = { native_session_id: 'native', delivery_id: 'delivery', ordinal: 0, part: { kind: 'text', text: 'notice' } }
  await assert.rejects(surface.receive('outbox_delivery', item), /before flush/)
  assert.equal(acknowledgements.length, 0)
  allowFlush = true
  await assert.rejects(surface.receive('outbox_delivery', item), /after flush/)
  assert.equal(acknowledgements.length, 0)
  state.index = new EventIndex(durable)
  allowAck = true
  await Promise.all(Array.from({ length: 32 }, () => surface.receive('outbox_delivery', item)))
  assert.equal(events.length, 1)
  assert.equal(acknowledgements.length, 32)
  assert(acknowledgements.every((ack) => ack.body.receipt.event_seq === 0))
})

test('task requests serialize with token rotation and unrelated recovery leaves a healthy token alone', async () => {
  const surface = new Surface({})
  const agent = { session: { id: 'one', header: {} } }
  const state = { session: agent.session, serial: Promise.resolve(), settled: new Map(), lease_token: 'lease', expires: Date.now() / 1000 + 60 }
  const other = { session: { id: 'two', header: {} }, serial: Promise.resolve(), settled: new Map([['done', {}]]), lease_token: 'other', expires: state.expires }
  const turn = { result: { turn_id: 'turn', task_token: 'old' }, ended: false, claimed: new Set(), locals: new Set(), begin: Promise.resolve({ turn_id: 'turn' }) }
  surface.states.set('one', state)
  surface.states.set('two', other)
  surface.turns.set('one', turn)
  let releaseRequest
  let requestStarted
  const started = new Promise((resolve) => { requestStarted = resolve })
  const held = new Promise((resolve) => { releaseRequest = resolve })
  let token = 'old'
  surface.request = async (_path, _body, options) => {
    assert.equal(options.taskToken, token)
    requestStarted()
    await held
    assert.equal(options.taskToken, token)
    return { json: async () => ({ ok: true }) }
  }
  surface.post = async (path) => {
    if (path === '/heartbeat') return { expires: state.expires }
    if (path === '/attach') return { lease_token: 'other', expires: state.expires }
    if (path.endsWith('/claim')) { token = 'new'; return { task_token: token } }
    throw new Error('unexpected post ' + path)
  }
  surface.reconcileState = async (value) => { assert.equal(value, other); value.settled.clear() }
  const request = surface.task(agent, '/preferences', {})
  await started
  const claim = surface.claim(agent, [{ id: 'new-input', source: { kind: 'user', principal: 'guest' }, content: [{ type: 'text', text: 'hello' }] }])
  const pulse = surface.pulse()
  assert.equal(token, 'old')
  releaseRequest()
  await Promise.all([request, claim, pulse])
  assert.equal(turn.result.task_token, 'new')
})

test('claiming an inbox item preserves the task token when Core does not rotate it', async () => {
  const surface = new Surface({})
  const agent = { session: { id: 'one' } }
  const state = { session: agent.session, serial: Promise.resolve(), lease_token: 'lease' }
  const turn = { result: { turn_id: 'turn', task_token: 'valid' }, ended: false, claimed: new Set(), locals: new Set(), begin: Promise.resolve({ turn_id: 'turn' }) }
  surface.states.set('one', state)
  surface.turns.set('one', turn)
  surface.post = async () => ({ claimed_inbox_ids: ['item'] })
  await surface.claim(agent, [{ id: 'azimuthd:inbox:item' }])
  assert.equal(turn.result.task_token, 'valid')
})

test('a contender losing the physical lock never commits a replacement lease', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'azimuthd-lock-'))
  const agent = { session: { id: 'native', header: {} }, whenIdle: async () => {} }
  const ctx = { sessionQuery: { observeSession: async () => ({ events: [], [Symbol.dispose]() {} }) } }
  const writer = new Surface(ctx), contender = new Surface(ctx)
  let commits = 0
  for (const surface of [writer, contender]) {
    surface.post = async (path) => {
      if (path === '/lock-path') return { native_lock_path: join(directory, 'native.lock') }
      if (path === '/attach') { commits++; return { lease_token: 'lease', expires: Date.now() / 1000 + 30 } }
      if (path === '/reconcile') return { sessions: [{}] }
      if (path === '/detach') return {}
      throw new Error(path)
    }
    surface.schedulePulse = () => {}
    surface.stream = async () => {}
  }
  try {
    const state = await writer.attachAgent(agent)
    await assert.rejects(contender.attachAgent(agent), /native_session_busy/)
    assert.equal(commits, 1)
    state.expires = 0
    await writer.post('/attach', {})
    await writer.reconcileState(state)
    assert.equal(commits, 2)
  } finally {
    await writer.close()
    await contender.close()
    await rm(directory, { recursive: true })
  }
})

for (const committed of [false, true]) test(`unconfirmed collaborator claim recovers safely when committed=${committed}`, async () => {
  const surface = new Surface({})
  const agent = { session: { id: 'native', header: {} } }
  const state = { session: agent.session, serial: Promise.resolve(), settled: new Map(), lease_token: 'lease', expires: Date.now() / 1000 + 30 }
  const turn = { nativeKey: 'native:1', nativeTurn: 1, result: { turn_id: 'turn', task_token: 'owner' },
    ended: false, locals: new Set(), claimed: new Set(), begin: Promise.resolve({ turn_id: 'turn' }) }
  surface.states.set('native', state)
  surface.turns.set('native', turn)
  const accepted = new Map()
  let recover = false
  surface.post = async (path, body) => {
    if (path.endsWith('/claim')) {
      if (committed) for (const message of body.native_messages) accepted.set(message.id, message)
      throw new Error('lost claim')
    }
    if (path === '/heartbeat') return { expires: state.expires }
    if (path === '/attach') return { lease_token: 'renewed', expires: state.expires }
    if (path === '/reconcile') {
      assert.equal(turn.result.task_token, null)
      assert.equal(body.sessions[0].native_messages[0].input_principal.kind, 'collaborator')
      if (!recover) throw new Error('still offline')
      for (const message of body.sessions[0].native_messages) accepted.set(message.id, message)
      return { sessions: [{ turn_id: 'turn', task_token: 'collaborator' }] }
    }
    throw new Error(path)
  }
  await surface.claim(agent, [{ id: 'guest-message', source: { kind: 'user', principal: 'guest' }, content: [{ type: 'text', text: 'steer' }] }])
  assert.equal(turn.result.task_token, null)
  await assert.rejects(surface.pulse(), /still offline/)
  await assert.rejects(surface.task(agent, '/preferences', {}), /No active/)
  recover = true
  await surface.pulse()
  assert.equal(turn.result.task_token, 'collaborator')
  assert.equal(turn.pendingClaims.size, 0)
  assert.equal(accepted.size, 1)
})

test('a one-shot terminal flush failure retries before releasing the active Core turn', async () => {
  const surface = new Surface({})
  const agent = { session: { id: 'native', header: {} } }
  const state = { session: agent.session, agent, serial: Promise.resolve(), index: new EventIndex(),
    settled: new Map(), pendingEnds: new Map(), lease_token: 'lease', expires: Date.now() / 1000 + 30 }
  const turn = { nativeKey: 'native:1', nativeTurn: 1, result: { turn_id: 'turn', task_token: 'valid' },
    begin: Promise.resolve(), consumed: new Set(), pendingClaims: new Map(), pendingInbox: new Set() }
  surface.states.set('native', state)
  surface.turns.set('native', turn)
  let flushes = 0, coreRunning = true
  surface.flush = async () => { if (++flushes === 1) throw new Error('one-shot flush fault') }
  surface.post = async (path, body) => {
    if (path === '/heartbeat') return { expires: state.expires }
    if (path === '/attach') return { active_turn_summary: { native_turn_key: turn.nativeKey } }
    if (path === '/reconcile') {
      assert(flushes > 1)
      assert.equal(body.sessions[0].settled_turns.length, 1)
      coreRunning = false
      return { sessions: [{ uncertain: false }] }
    }
    throw new Error(path)
  }
  surface.observe(agent.session, { seq: 0, type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } })
  await state.serial
  assert(coreRunning)
  assert.equal(state.settled.size, 0)
  assert.equal(state.pendingEnds.size, 1)
  await surface.pulse()
  assert.equal(coreRunning, false)
  assert.equal(state.pendingEnds.size, 0)
})
