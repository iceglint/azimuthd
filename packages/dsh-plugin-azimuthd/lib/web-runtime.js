import { randomUUID } from 'node:crypto'
import { readFile, mkdir, open, rename, unlink } from 'node:fs/promises'
import { join } from 'node:path'
import { defaultDir } from './runtime.js'

export async function publishWebRuntime(ctx, instance) {
  const web = ctx.get('webApp'), connection = ctx.get('connection')
  if (!web || !connection) return () => {}
  const profile = ctx.get('profileContext')?.name || 'web'
  if (!/^[\w.-]+$/.test(profile)) throw new Error('Invalid DSH profile name')
  const stat = await readFile(`/proc/${process.pid}/stat`, 'utf8')
  const processStartTime = stat.slice(stat.lastIndexOf(')') + 2).split(/\s+/)[19]
  if (!/^\d+$/.test(processStartTime)) throw new Error('Process generation unavailable')
  const directory = defaultDir()
  await mkdir(directory, { recursive: true, mode: 0o700 })
  const path = join(directory, `dsh-web-${profile}.runtime.json`)
  const temporary = `${path}.${randomUUID()}.tmp`
  const advertised = web.getAdvertisedUrl()
  const record = { pid: process.pid, process_start_time: processStartTime, instance_id: instance, profile,
    advertised_url: advertised, authenticated_url: connection.authenticatedUrl(advertised) }
  const file = await open(temporary, 'wx', 0o600)
  try { await file.writeFile(JSON.stringify(record) + '\n'); await file.sync() } finally { await file.close() }
  await rename(temporary, path)
  return async () => {
    const current = await readFile(path, 'utf8').then(JSON.parse).catch(() => null)
    if (current?.instance_id === instance && current.pid === process.pid && current.process_start_time === processStartTime) {
      await unlink(path).catch((error) => { if (error.code !== 'ENOENT') throw error })
    }
  }
}
