/** Exact native DSH seed production; do not start the ACP loop or a model. */
import { createRequire } from 'node:module'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { isDeepStrictEqual } from 'node:util'

function fail(code) {
  throw Object.assign(new Error(code), { forkCode: code })
}

function textContent(message) {
  return (message?.content ?? []).filter(block => block.type === 'text').map(block => block.text).join('')
}

function markers(content) {
  return [...content.matchAll(/^\[cortex-input:([A-Za-z0-9_.:-]+)\]/gm)]
}

function userCut(event, inputId) {
  if (event.data.source?.kind !== 'user') return null
  const content = event.data.content
  const found = []
  for (const [blockIndex, block] of content.entries()) {
    if (block.type !== 'text') continue
    for (const match of markers(block.text)) found.push({input: match[1], index: match.index, blockIndex})
  }
  const places = found.flatMap((entry, i) => entry.input === inputId ? [i] : [])
  if (places.length === 0) return null
  if (places.length !== 1) fail('fork_native_point_ambiguous')
  const current = found[places[0]]
  const next = found[places[0] + 1]
  if (!next) return event
  // Current ACP builds aggregate textual inputs with two newlines (prompt_for).
  // Inline media has no per-input position in an aggregate prompt; do not guess.
  if (content.some(block => block.type !== 'text')) fail('fork_input_media_not_separable')
  if (next.blockIndex !== current.blockIndex) {
    return {...event, data: {...event.data, content: content.slice(0, next.blockIndex)}}
  }
  const block = content[current.blockIndex]
  if (block.text.slice(next.index - 2, next.index) !== '\n\n') fail('fork_input_not_separable')
  return {...event, data: {...event.data, content: [
    ...content.slice(0, current.blockIndex), {...block, text: block.text.slice(0, next.index - 2)},
  ]}}
}

export function selectPrefix(events, point) {
  const candidates = []
  let turn = null
  let candidateTurn = null
  for (const event of events) {
    if (event.type === 'turn/start') turn = event.data.turn
    if (event.type === 'turn/end') turn = null
    if (event.type === 'user/message') {
      if (point.input_id) {
        const selected = userCut(event, point.input_id)
        if (selected) candidates.push(selected)
      } else if (event.data.source?.kind === 'user' && point.turn_input_ids?.length && markers(textContent(event.data))
        .some(marker => point.turn_input_ids.includes(marker[1]))) {
        candidateTurn = turn
      }
    }
    if (!point.input_id && event.type === 'assistant/message'
        && (point.turn ? point.turn === event.data.turn : candidateTurn === event.data.turn)
        && (!point.assistant_id || point.assistant_id === event.data.message?.id)
        && (!point.assistant_text || point.assistant_text === textContent(event.data.message))) {
      candidates.push(event)
    }
  }
  if (candidates.length !== 1) fail(candidates.length ? 'fork_native_point_ambiguous' : 'fork_native_point_unconfirmed')
  const [chosen] = candidates
  if (events[chosen.seq]?.seq !== chosen.seq) fail('fork_native_sequence_invalid')
  return [...events.slice(0, chosen.seq), chosen]
}

function forgetPendingWork(prefix) {
  // In this DSH release, a seeded Agent folds inherited native inbox splices.
  // They are transport custody, not model messages; neutralize that projection
  // without shifting seq values referenced by the actual native history.
  return prefix.map(event => event.type === 'agent/inbox/spliced'
    ? {...event, data: {target: event.data.target, start: 0, inserted: []}} : event)
}

export async function nativeStorage(release, root, action) {
  const require = createRequire(join(resolve(release), 'package.json'))
  const load = name => import(pathToFileURL(require.resolve('@deepseek-ai/' + name)).href)
  const [{Context}, Session, Storage] = await Promise.all([
    load('cordis'), load('dsh-session'), load('dsh-session-persistence-jsonl'),
  ])
  const ctx = new Context()
  const service = ctx.plugin(Session.default)
  let storage
  try {
    await service.await()
    storage = ctx.plugin(Storage, {root})
    await storage.await()
    return await action(ctx.get('sessionPersistence'), Session)
  } finally {
    try { await storage?.dispose() } finally { await service.dispose() }
  }
}

export async function forkDsh(request) {
  const {release, root, parentId, childId, cwd, point, leaseValues} = request
  if (!parentId || !childId || parentId === childId
      || (!point.input_id && (!point.turn && !point.turn_input_ids?.length
        || !point.assistant_id && !point.assistant_text))) fail('fork_missing_native_point')
  return await nativeStorage(release, root, async (store, Session) => {
    const parent = await store.open(parentId, 'read')
    let prefix
    let agentPreset
    try {
      if (parent.header.cwd !== cwd) fail('fork_native_workspace_mismatch')
      agentPreset = parent.header.agentPreset
      prefix = forgetPendingWork(selectPrefix((await parent.read()).events, point))
    } finally {
      await parent.close()
    }
    if (leaseValues?.length) {
      let encoded = JSON.stringify(prefix)
      for (const value of leaseValues) {
        if (value) encoded = encoded.replaceAll(value, '[expired or parent Cortex lease]')
      }
      prefix = JSON.parse(encoded)
    }
    const seed = Session.buildForkSeed(prefix, prefix.length - 1)
    if (!await store.stat(childId)) {
      const child = await store.create({id: childId, cwd, version: Session.SESSION_FORMAT_VERSION,
        ...(agentPreset === undefined ? {} : {agentPreset}), createdAt: Date.now(), isSeeded: true},
      {inheritedEventCount: prefix.length})
      try { await child.append(seed); await child.flush() } finally { await child.close() }
    }
    const restored = await store.open(childId, 'read')
    try {
      if (restored.header.cwd !== cwd || restored.inheritedEventCount !== prefix.length
        || !isDeepStrictEqual((await restored.read(0, seed.length)).events, seed)) fail('fork_native_child_mismatch')
    } finally { await restored.close() }
    return {id: childId, seq: prefix.length - 1}
  })
}

if (import.meta.main) {
  try {
    let body = ''
    for await (const chunk of process.stdin) body += chunk
    console.log(JSON.stringify(await forkDsh(JSON.parse(body))))
  } catch (error) {
    // Native parser exceptions can include content from the source log.
    console.log(JSON.stringify({error: error.forkCode ?? 'fork_dsh_native_storage_failed'}))
  }
}
