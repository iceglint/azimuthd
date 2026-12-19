// Observe native requests and completed steps; public steering uses native events.
import net from 'node:net';
import {randomUUID} from 'node:crypto';
import {setTimeout as delay} from 'node:timers/promises';
export const name = 'cortex-consumption';

function report(socketPath, value) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(socketPath);
    let buffer = '';
    socket.setTimeout(10000, () => socket.destroy(new Error('Cortex observer timed out')));
    socket.on('error', reject);
    socket.on('close', () => reject(new Error('Cortex bridge closed before replying')));
    socket.on('connect', () => socket.write(JSON.stringify(value) + '\n'));
    socket.on('data', chunk => {
      buffer += chunk.toString();
      const end = buffer.indexOf('\n');
      if (end < 0) return;
      try { resolve(JSON.parse(buffer.slice(0, end))); }
      catch (error) { reject(error); }
      finally { socket.end(); }
    });
  });
}

function inputIds(messages) {
  const ids = new Set();
  for (const message of messages) {
    if (message.role !== 'user') continue;
    for (const block of message.content) {
      if (block.type !== 'text') continue;
      for (const match of block.text.matchAll(/^\[cortex-input:([A-Za-z0-9_.:-]+)\]/gm)) ids.add(match[1]);
    }
  }
  return [...ids];
}

export function apply(ctx, config) {
  const send = value => report(config.socketPath, value);
  const admitted = new WeakMap();
  // pre-step alone is not consumption. Match its actual accepted payload to
  // the provider attempt that went on to durably commit an assistant message.
  ctx.on('agent/pre-step', async ({agent, turn, step}, next) => {
    const decision = await next();
    const previous = admitted.get(agent);
    admitted.set(agent, {turn, step, textSeen: previous?.turn === turn && previous.textSeen,
      ids: decision.kind === 'enter' ? inputIds(decision.messages) : []});
    return decision;
  });
  ctx.on('agent/assistant-stream', ({agent, frame}) => {
    const state = admitted.get(agent);
    if (!state) return;
    if (frame.type === 'start' && frame.turn === state.turn && frame.step === state.step) {
      state.attempt = frame.attemptId;
    } else if (frame.type === 'chunk' && state.attempt === frame.attemptId &&
        frame.chunk.type === 'text-delta' && frame.chunk.text) {
      // The ACP update can still be in flight when request-error fires.
      state.textSeen = true;
    } else if (frame.type === 'end' && state.attempt === frame.attemptId &&
        frame.outcome?.kind === 'committed' && frame.outcome.eventType === 'assistant/message') {
      state.committed = true;
    }
  });
  ctx.on('agent/request-error', async ({agent, turn, step, failure, signal}, next) => {
    // TRANSPORT already belongs to the installed native retry plugin.
    if (failure.code !== 'STREAM_CLOSED') return next();
    const downstream = await next();
    const state = admitted.get(agent);
    if (downstream || signal.aborted || state?.turn !== turn || state.step !== step || state.textSeen) {
      return downstream;
    }
    let decision;
    try {
      decision = await send({action:'stream_retry', sessionId:agent.session.id,
        code:failure.code, retryAfterMs:failure.providerRetryAfterMs});
    } catch (error) {
      ctx.logger.warn(`Cortex DSH stream retry decision unavailable: ${error.message}`);
      return downstream;
    }
    if (!Number.isFinite(decision.delayMs) || signal.aborted) return downstream;
    await delay(decision.delayMs, undefined, {signal});
    return {kind:'retry'};
  });
  async function flush(agent) {
    const state = admitted.get(agent);
    if (!state?.committed || !state.ids.length) return;
    try {
      await send({action: 'step_receipt', ids: state.ids, sessionId: agent.session.id});
      state.ids = [];
    } catch (error) {
      ctx.logger.warn(`Cortex completed-step receipt failed: ${error.message}`);
    }
  }
  async function steer(agent, event) {
    try {
      const value = await send({action: 'hook', event, sessionId: agent.session.id});
      const text = event === 'Stop' ? value.reason : value.hookSpecificOutput?.additionalContext;
      if (!text) return;
      return {id:randomUUID(), role:'user', source:{kind:'hooks-codex'}, content:[{type:'text', text}]};
    } catch (error) {
      ctx.logger.warn(`Cortex native steer failed (${event}): ${error.message}`);
    }
  }

  ctx.on('llm/stream', async function* (options, next) {
    const ids = inputIds(options.messages);
    if (ids.length) {
      try {
        await send({action:'request', ids, sessionId:options.sessionId});
      } catch (error) {
        ctx.logger.warn(`Cortex request receipt failed: ${error.message}`);
      }
    }
    yield* next();
  });
  ctx.on('agent/turn-stopping', async ({agent}) => {
    await flush(agent);
    if (config.nativeSteer) {
      const message = await steer(agent, 'Stop');
      if (message) agent.steer(message);
    }
  });
  ctx.on('tools/pre-execute', async (exec, next) => {
    if (exec.agent) await flush(exec.agent);
    await send({action:'tool', stage:'before', sessionId:exec.agent?.session?.id,
      callId:exec.callId, name:exec.name, arguments:exec.arguments});
    return next();
  });
  ctx.on('tools/post-execute', async (exec, result, next) => {
    await send({action:'tool', stage:'after', sessionId:exec.agent?.session?.id,
      callId:exec.callId, name:exec.name, isError:result.isError});
    const after = await next();
    if (!config.nativeSteer || !exec.agent) return after;
    const message = await steer(exec.agent, 'PostToolUse');
    if (message) return {...after, additionalContexts:[message, ...(after.additionalContexts ?? [])]};
    return after;
  });
}
