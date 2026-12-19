"""Tiny command-hook client for the installed official dsh-hooks-codex bridge."""
import json
import socket
import sys


def read_session_id(stream):
    # hooks-codex serializes session_id first (from base()); tool_response
    # can be arbitrarily larger. Parse only the header, but drain the pipe
    # before responding so the plugin can finish writing without EPIPE.
    header = stream.read(4096)
    while stream.read(65536):
        pass
    try:
        field = header.decode('utf-8', errors='replace').lstrip()
        if not field.startswith('{'):
            return None
        decoder = json.JSONDecoder()
        field = field[1:].lstrip()
        if not field.startswith('"'):
            return None
        key, end = decoder.raw_decode(field)
        value = field[end:].lstrip()
        if key != 'session_id' or not value.startswith(':'):
            return None
        value = value[1:].lstrip()
        if not value.startswith('"'):
            return None
        session_id, end = decoder.raw_decode(value)
        if isinstance(session_id, str) and value[end:].lstrip().startswith((',', '}')):
            return session_id or None
    except ValueError:
        pass
    return None


def main():
    session_id = read_session_id(sys.stdin.buffer)
    request = {'action': 'hook', 'event': sys.argv[2], 'sessionId': session_id}
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(10)
        client.connect(sys.argv[1])
        client.sendall((json.dumps(request, ensure_ascii=False) + '\n').encode())
        with client.makefile('rb') as stream:
            response = json.loads(stream.readline())
    print(json.dumps(response, ensure_ascii=False))


if __name__ == '__main__':
    main()
