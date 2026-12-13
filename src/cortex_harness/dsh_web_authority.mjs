import { createConnection } from 'node:net';

export const name = 'cortex-web-authority';
export const inject = ['web'];

// This pipe carries one phase and one yes/no answer. It has no task token,
// browser credentials, query body, or database access.
function allowed(path, phase) {
  return new Promise((resolve) => {
    const socket = createConnection(path);
    let reply = '';
    const finish = (outcome) => { socket.destroy(); resolve(outcome); };
    socket.setTimeout(2000, () => finish(false));
    socket.on('error', () => finish(false));
    socket.on('connect', () => socket.write(phase + '\n'));
    socket.on('data', (chunk) => {
      reply += chunk.toString();
      if (reply.includes('\n')) finish(reply === 'allow\n');
    });
    socket.on('end', () => finish(false));
  });
}

export function apply(ctx, cfg) {
  const web = ctx.web;
  const ready = web.searchReady.bind(web), search = web.search.bind(web);
  web.searchReady = async (...args) =>
    await allowed(cfg.socketPath, 'discover') && await ready(...args);
  web.search = async (...args) => {
    if (!(await allowed(cfg.socketPath, 'invoke'))) {
      throw new Error('web_search is not available in this turn');
    }
    return search(...args);
  };
}
