#!/usr/bin/env python3
from pathlib import Path
import sys
root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / 'src'), *(str(p) for p in sorted((root / 'extensions').glob('*/src')) if p.is_dir())]
from azimuthd.core.edge.http.task_mcp import main
if __name__ == '__main__': main()
