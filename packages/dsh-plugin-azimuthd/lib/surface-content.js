import { createReadStream } from 'node:fs'
import { readFile } from 'node:fs/promises'
import { basename } from 'node:path'

export function nativeParts(ctx, content) {
  return content.flatMap((part) => {
    if (part.type === 'text') return part.text ? [{ kind: 'text', text: part.text }] : []
    if (part.type === 'image' || part.type === 'file') {
      const attachments = ctx.get('attachments')
      const path = part.type === 'image' ? attachments?.imageHostPath(part.attachment) : attachments?.fileHostPath(part.attachment)
      if (!path) throw new Error('Native attachment has no host path')
      return [{ kind: part.type, path, name: part.attachment.name || basename(path), media_type: part.attachment.mediaType || '' }]
    }
    return []
  })
}

export async function nativeContent(ctx, parts) {
  const content = []
  for (const part of parts) {
    if (['text', 'markdown'].includes(part.kind)) content.push({ type: 'text', text: part.text })
    else if (part.kind === 'diff') content.push({ type: 'text', text: part.text || JSON.stringify(part.files, null, 2) })
    else {
      const attachments = ctx.get('attachments')
      if (!attachments) throw new Error('Native attachment service unavailable')
      const name = part.name || basename(part.path)
      const attachment = part.kind === 'image'
        ? await attachments.saveImage({ data: await readFile(part.path), mediaType: part.media_type || undefined, name })
        : await attachments.saveFileStream({ data: createReadStream(part.path), name })
      content.push({ type: part.kind === 'image' ? 'image' : 'file', attachment })
    }
  }
  return content
}
