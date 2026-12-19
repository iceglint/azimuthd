"""QQ workspace/read-write roots shared by native and standalone admission."""
from __future__ import annotations
from pathlib import Path
import re
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from azimuthd.surfaces.qq.product.configs import GroupBinding

def native_writable_roots(binding: GroupBinding) -> list[Path]:
    """Use the binding's workspace, environment and private data workspace.

    Private Controller data-workspace is an existing workspace-owned storage
    root, commonly a symlink outside the control directory. Do not follow
    arbitrary workspace links or add external roots for a public binding.
    """
    from azimuthd.surfaces.qq.product.configs.paths import strict_descendant

    roots = [binding.workspace.resolve()]
    # A public binding may consume the host's shared interpreter/dependencies,
    # but only workspace-local environments are public writable state.
    if not binding.is_public or strict_descendant(binding.env_path, binding.workspace):
        roots.append(binding.env_path.resolve())
    if not binding.is_public:
        if binding.execution_resources is not None:
            roots.extend(path.resolve() for path in binding.execution_resources.additional_writable_roots)
        data = binding.workspace / 'data-workspace'
        if data.is_symlink() and data.is_dir():
            roots.append(data.resolve())
    return list(dict.fromkeys(roots))

def workspace_continuations(workspace: Path) -> dict[str, str]:
    """Preserve long ``AGENTS.md`` guidance beyond per-file native rule caps without mutating ``AGENTS.md``."""
    source = workspace / "AGENTS.md"
    if not source.exists():
        return {}
    text = source.read_text(encoding="utf-8")
    if len(text.encode("utf-8")) <= 24000:
        return {}
    prefix = text.encode("utf-8")[:24000].decode("utf-8", errors="ignore")
    headings = list(re.finditer(r"(?m)^#{1,6} ", prefix))
    start = headings[-1].start() if headings else prefix.rfind("\n") + 1
    if start == 0:
        start = len(prefix)
    tail = text[start:]
    chunks: dict[str, str] = {}
    while tail:
        part = tail.encode("utf-8")[:16000].decode("utf-8", errors="ignore")
        if len(part) < len(tail) and "\n" in part:
            part = part[: part.rfind("\n") + 1]
        chunks[f"qq-workspace-continuation-{len(chunks) + 1}.md"] = part
        tail = tail[len(part) :]
    return chunks
