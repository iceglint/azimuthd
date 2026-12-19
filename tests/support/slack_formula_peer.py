"""A small subprocess peer for the renderer's file/JSON protocol, not a rasterizer."""
import json
from pathlib import Path
import struct
import sys
import zlib


def main():
    request = json.loads(Path(sys.argv[2]).read_text())
    options = json.loads(Path(sys.argv[0]).with_suffix('.json').read_text())
    with Path(options['trace']).open('a') as log:
        print(json.dumps(request), file=log)
    is_paragraph = 'paragraphs' in request
    kind = 'paragraph' if is_paragraph else 'formula'
    entries = request['paragraphs' if is_paragraph else 'formulas']
    if options['reject_paragraph'] and is_paragraph:
        print(json.dumps({'error': 'paragraph_renderer_failed', 'stage': 'launch'}))
        return
    formulas = [f for p in entries for f in p['formulas']] if is_paragraph else entries
    if any('bogusmacro' in f['latex'] for f in formulas):
        print(json.dumps({'error': 'formula_invalid'}))
        return
    # The child enforces the renderer's job size, without prescribing how the
    # caller should partition a large report across accepted jobs.
    if len(entries) > 20:
        print(json.dumps({'error': 'formula_limit'}))
        return
    result = {'version': 2, 'renderer': kind, 'overflow_checked': True,
              'math_preserved': True, 'text_preserved': True, 'images': [], 'paragraphs': []}
    bounds = {'x': 0, 'y': 0, 'width': 20, 'height': 10}
    for i, entry in enumerate(entries):
        name = f'{kind}-{i + 1}' + ('-1.png' if is_paragraph else '.png')
        # Different source inputs generate distinguishable payloads; these
        # synthetic pixels do not stand in for visual typesetting assertions.
        color = sum(json.dumps(entry).encode()) % 255
        (Path(request['output_dir']) / name).write_bytes(page_png(color))
        image = {'index': i, 'name': name, 'width': 40, 'height': 20}
        if is_paragraph:
            image.update(page=0, clip=bounds)
            result['paragraphs'].append({'index': i, 'page_count': 1, 'capture_bounds': bounds})
        result['images'].append(image)
    print(json.dumps(result))


def page_png(color):
    def chunk(kind, data):
        return struct.pack('>I', len(data)) + kind + data + struct.pack('>I', zlib.crc32(kind + data))

    return (b'\x89PNG\r\n\x1a\n'
            + chunk(b'IHDR', struct.pack('>IIBBBBB', 40, 20, 8, 2, 0, 0, 0))
            + chunk(b'IDAT', zlib.compress((b'\x00' + bytes([color, 40, 120]) * 40) * 20))
            + chunk(b'IEND', b''))


if __name__ == '__main__':
    main()
else:
    import pytest


    @pytest.fixture
    def slack_formula_peer(tmp_path):
        def start(*, reject_paragraph=False):
            node = tmp_path / 'formula-peer'
            trace = tmp_path / 'renderer-jobs.jsonl'
            node.write_text('#!' + sys.executable + '\n' + Path(__file__).read_text())
            node.chmod(0o700)
            node.with_suffix('.json').write_text(json.dumps({
                'trace': str(trace), 'reject_paragraph': reject_paragraph,
            }))
            return {'node': str(node), 'chromium': str(node)}, trace
        return start
