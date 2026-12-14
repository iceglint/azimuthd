"""Read native Slack host status through its existing service-account socket."""
import json,socket
from pathlib import Path
def status(root):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
        client.settimeout(30);client.connect(str(Path(root)/'execution-control.sock'))
        client.sendall(b'{"action":"status"}\n');raw=b''
        while not raw.endswith(b'\n'):
            piece=client.recv(65536)
            if not piece:raise RuntimeError('unconfirmed native host response')
            raw+=piece
    return json.loads(raw)
