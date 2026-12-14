"""Length-framed local UDS request/receipt; no content truncation or Core import."""
import asyncio
import json
import struct


async def read(reader):
    size = struct.unpack('!Q', await reader.readexactly(8))[0]
    return json.loads(await reader.readexactly(size))


async def write(writer, value):
    data = json.dumps(value, ensure_ascii=False).encode()
    writer.write(struct.pack('!Q', len(data)) + data)
    await writer.drain()


async def request(path, value):
    reader, writer = await asyncio.open_unix_connection(path)
    try:
        await write(writer, value)
        return await read(reader)
    finally:
        writer.close()
        await writer.wait_closed()
