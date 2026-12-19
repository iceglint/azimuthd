// Invoked only inside the compiled mount/network namespace. Keep DSH's real
// filesystem semantics (target versions, text decoding, guarded atomic edits).
import { LocalFileSystem } from '__CORTEX_FS_LOCAL__';
import { Context } from '__CORTEX_CORDIS__';
import { createInterface } from 'node:readline';
import { serialize, deserialize } from 'node:v8';
import { lstat, readlink } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';

const fs = new LocalFileSystem(new Context(), {cwd:process.cwd(), diffBasisMaxBytes:10 * 1024 * 1024});
const wire = value => new Promise((resolve, reject) => {
  process.stdout.write(serialize(value).toString('base64') + '\n', err => err ? reject(err) : resolve());
});
const input = createInterface({input: process.stdin});
const [line] = await (async () => { for await (const line of input) return [line]; return []; })();
const [method, args, signalIndex, rules] = deserialize(Buffer.from(line, 'base64'));
const signal = new AbortController().signal;
if (signalIndex >= 0) {
  if (method === 'resolve' || method === 'lstat') args[1] = {...args[1], signal};
  else args[signalIndex] = signal;
}
const writes = ['writeText', 'editText', 'patchText', 'deleteFile', 'moveFile'];
const under = (p, root) => p === root || p.startsWith(root + '/');
const absent = () => Object.assign(new Error('not found'), {code: 'FS_NOT_FOUND'});
async function guard(raw, write) {
  let path = resolve(raw);
  for (let links = 0; links <= 40; links++) {
    const rule = rules.find(r => under(path, r.path));
    if (!rule || rule.mode === 'deny') throw absent();
    if (write && rule.mode !== 'rw') {
      throw Object.assign(new Error('read-only filesystem'), {code: 'FS_PERMISSION_DENIED'});
    }
    // Walk even when the final target is missing: native fs-local can replace
    // a dangling link atomically rather than opening its inaccessible target.
    let cursor = rule.path;
    const remaining = path.slice(cursor.length).split('/').filter(Boolean);
    let foundLink = false;
    for (let i = 0; i < remaining.length; i++) {
      cursor += '/' + remaining[i];
      let info;
      try { info = await lstat(cursor); }
      catch (err) {
        if (err.code === 'ENOENT' || err.code === 'ENOTDIR') return;
        throw err;
      }
      if (info.isSymbolicLink()) {
        path = resolve(dirname(cursor), await readlink(cursor), ...remaining.slice(i + 1));
        foundLink = true;
        break;
      }
    }
    if (!foundLink) return;
  }
  throw absent();
}
try {
  const write = writes.includes(method);
  if (method === 'resolve' || method === 'lstat') await guard(args[0], false);
  else {
    await guard(args[0].displayPath, write);
    await guard(args[0].targetKey, write);
    if (method === 'moveFile') {
      await guard(args[1].displayPath, true);
      await guard(args[1].targetKey, true);
    }
  }
  if (method === 'streamText') {
    for await (const chunk of await fs.streamText(...args)) await wire({chunk});
  } else if (method === 'watch') {
    const close = await fs.watch(args[0], error => {
      wire({chunk: error?.message ?? null}).catch(() => process.exit(1));
    }, signal);
    await wire({watching: true});
    // The parent terminates the worker on close or abort.
    await new Promise(resolve => process.on('SIGTERM', resolve));
    await close();
  } else {
    await wire({value: await fs[method](...args)});
  }
} catch (error) {
  await wire({error: error.code || 'FS_IO_ERROR', message: error.message});
}
