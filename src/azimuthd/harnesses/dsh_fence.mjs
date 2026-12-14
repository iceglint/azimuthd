// DSH filesystem policy with native fs-local I/O in the shell's projection.
// Checking host realpath and then opening on the host is not confinement:
// a concurrent shell call can replace an ancestor between the two actions.
export const name = 'cortex-public-fence';
export const inject = ['fs', 'shell'];
import { readFileSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { resolve, isAbsolute } from 'node:path';
import { createInterface } from 'node:readline';
import { serialize, deserialize } from 'node:v8';
import { FsError } from '__CORTEX_FS_MODULE__';

const under = (path, root) => path === root || path.startsWith(root + '/');

export function apply(ctx, config) {
  if (!config.runner || !config.worker || !['workspace-write', 'read-only'].includes(config.mode)) throw new Error('public filesystem executor is required');
  attach(ctx, config);
  constrainShell(ctx, config);
}

export function constrainShell(ctx, config) {
  const execute = ctx.shell.execute.bind(ctx.shell);
  ctx.shell.execute = async spec => {
    const candidate = await ctx.fs.resolve(spec.workdir || config.workspace, {signal:spec.signal});
    if ((await ctx.fs.stat(candidate, spec.signal))?.type !== 'directory') {
      throw new FsError('working directory not found', 'FS_NOT_FOUND');
    }
    // Never chdir on the host to a caller-selected directory. Preserve the
    // selected directory inside bwrap and clamp any upstream escalation.
    return execute({...spec, workdir: config.workspace,
      sandboxPolicy: {...spec.sandboxPolicy, mode: config.mode, workspaceRoot: config.workspace},
      dshEnv: {...spec.dshEnv, CORTEX_PUBLIC_WORKDIR:ctx.fs.processPath(candidate)},
    });
  };
}

// Export the rule layer separately for deterministic contract tests.
export function attach(ctx, config) {
  const spec = JSON.parse(readFileSync(config.maskFile, 'utf8'));
  const rules = [...spec.rules].reverse();
  if (!spec.version.startsWith('1:')) throw new Error('unsupported public filesystem layout');

  const fs = ctx.fs;
  const check = (path, write = false) => {
    const rule = isAbsolute(path) && rules.find(r => under(path, r.path));
    if (!rule || rule.mode === 'deny') throw new FsError('not found', 'FS_NOT_FOUND');
    if (write && rule.mode !== 'rw') throw new FsError('read-only filesystem', 'FS_PERMISSION_DENIED');
  };
  const target = (t, write) => {
    check(resolve(config.workspace, t.displayPath), write);
    check(fs.processPath(t), write);
  };
  const signals = {resolve: -1, lstat: -1, stat: 1, listDir: 1, readText: 1,
    streamText: 1, readBytes: 1, readByteRange: 2, watch: 2, writeText: 3, editText: 3,
    patchText: 3, deleteFile: 2, moveFile: 3};
  async function* call(method, args) {
    const idx = signals[method];
    const signal = idx < 0 ? args[1]?.signal ?? args[2] : args[idx];
    signal?.throwIfAborted();
    args = [...args];
    if (idx < 0) {
      args.length = 2;
      args[1] = {cwd: args[1]?.cwd};
    } else {
      args[idx] = undefined;
    }
    let failure;
    const child = spawn(config.runner, ['--fs-worker', '--', process.execPath, config.worker],
      {stdio: ['pipe', 'pipe', 'ignore'], signal});
    const complete = new Promise(done => {
      child.once('error', err => {failure = err;});
      child.once('close', done);
    });
    child.stdin.on('error', err => {failure ??= err;});
    child.stdin.end(serialize([method, args, idx < 0 ? 1 : idx, rules]).toString('base64') + '\n');
    try {
      for await (const line of createInterface({input:child.stdout})) {
        const item = deserialize(Buffer.from(line, 'base64'));
        if (item.error) throw new FsError(item.message, item.error);
        yield item;
      }
      if (await complete !== 0 || failure) {
        throw new FsError('public filesystem executor stopped',
          signal?.aborted ? 'FS_ABORTED' : 'FS_IO_ERROR');
      }
    } finally {
      child.kill();
    }
  }
  const once = async (method, args) => {
    for await (const item of call(method, args)) return item.value;
    throw new FsError('public filesystem executor returned no result', 'FS_IO_ERROR');
  };
  const originalResolve = fs.resolve.bind(fs);
  fs.resolve = async (path, opts) => {
    const expanded = path === '~' || path.startsWith('~/') ? config.workspace + path.slice(1) : path;
    const absolute = resolve(opts?.cwd || config.workspace, expanded);
    check(absolute);
    const result = config.worker ? await once('resolve', [absolute, opts]) : await originalResolve(absolute, opts);
    target(result);
    return result;
  };
  const lstat = fs.lstat?.bind(fs);
  if (lstat) fs.lstat = async (path, opts, signal) => {
    const checked = await fs.resolve(path, opts);
    const args = [checked.displayPath, opts, signal];
    return config.worker ? once('lstat', args) : lstat(...args);
  };

  let writeTail = Promise.resolve();
  for (const method of ['stat', 'listDir', 'readText', 'streamText', 'readBytes', 'readByteRange', 'watch',
    'writeText', 'editText', 'patchText', 'deleteFile', 'moveFile']) {
    if (typeof fs[method] !== 'function') continue;
    const op = fs[method].bind(fs);
    const write = ['writeText', 'editText', 'patchText', 'deleteFile', 'moveFile'].includes(method);
    fs[method] = async (...args) => {
      target(args[0], write);
      if (method === 'moveFile') target(args[1], true);
      if (!config.worker) return op(...args);
      if (method === 'streamText') return (async function* () {
        for await (const item of call(method, args)) yield item.chunk;
      })();
      if (method === 'watch') {
        const abort = new AbortController();
        const changed = args[1];
        const watchSignal = args[2] ? AbortSignal.any([args[2], abort.signal]) : abort.signal;
        const iter = call(method, [args[0], undefined, watchSignal]);
        const first = await iter.next();
        if (!first.value?.watching) throw new FsError('file watcher could not start', 'FS_IO_ERROR');
        const running = (async () => {
          try {
            for await (const item of iter) changed(item.chunk === null ? undefined : new Error(item.chunk));
          } catch (error) { if (!watchSignal.aborted) changed(error); }
        })();
        return async () => { abort.abort(); await running; };
      }
      if (!write) return once(method, args);
      const result = writeTail.then(() => once(method, args));
      writeTail = result.catch(() => {});
      return result;
    };
  }
}
