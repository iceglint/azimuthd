"""Shared boundary for automatically learned preferences, not a registry text filter."""

from __future__ import annotations

import re


POLICY = """Preference vs. project record:
Keep only reusable owner behavior across tasks: communication and presentation, decision alignment,
collaboration and authorization boundaries, channel roles and default reviewer/worker models.
A durable technical decision can still be project knowledge, not a behavior preference. Do not
learn current project phases, milestones, experiment scope, concrete algorithms/model architecture,
losses/metric definitions/hyperparameters, or repository-specific paths, scripts, CLI invocations,
ports, branch/worktree names and checkpoint locations. They belong in project ledgers or docs;
not even an explicit owner instruction or a provisional marker turns these into a preference.
Split mixed evidence: keep the supported behavioral rule without embedding the technical example.
Apply the boundary to proposed rule text, not to original evidence or an owner's request to remove
an existing rule. A general rule about using a project ledger, or about explaining a metric, is valid.
"""

# High-confidence textual backstop; the prompts classify meaning. No size ceiling or tag allowlist.
# Do not match generic names such as AGENTS.md, tool names alone, URLs, or model default IDs.
_MARKERS = {
    'project_phase': re.compile(
        r'(?:当前|目前|最近|本阶段|现阶段|暂时)(?:阶段)?[，,：:\s]*(?:(?:暂时?|先)?(?:不做|不考虑|不覆盖|不训练|都不会考虑)|'
        r'(?:暂时?|先)?(?:只|仅)(?:先)?(?:做|跑|测|研究|覆盖|训练|支持)|先不(?:做|测|支持))'
        r'|\b(?:current phase|this (?:milestone|sprint))\b[^。.!?\n]*\b(?:scope|only|exclude[sd]?)\b'
        r'|\b(?:for now|this phase)\b[^。.!?\n]*\b(?:only (?:train|test|support|run)|out of scope)\b'
        r'|\bcurrently only (?:work on|train|test|support|cover|run)\b',
        re.IGNORECASE,
    ),
    'repo_path_or_cli': re.compile(
        r'(?<![\w/:.-])(?:[./]|[\w.-]+/)*(?:bin|src|docs|contracts|data-workspace|worktrees?|checkpoints?|weights|runs)'
        r'/[\w.+@-]+(?:/[\w.+*@-]+)*'
        r'|(?<![\w-])(?:OPEN-INBOX|PROBLEM-INVARIANTS)\.md\b'
        r'|(?:分支|\bbranch\b)[\x60 \t:：]+(?:feat|feature|fix|experiment|release)/[\w.-]+'
        r'|(?<![\w./-])[a-z][\w]*(?:-[\w]+)+[ \t]+(?:[\w-]+[ \t]+)*--[\w-]+',
    ),
    'service_port': re.compile(
        r'\b(?:localhost|(?:\d{1,3}\.){3}\d{1,3}):\d{2,5}\b'
        r'|(?:端口|\bport\b)[\x60\s:=：为在是]+\d{2,5}\b'
        r'|\x60:\d{4,5}\x60'
        r'|(?:绑定|监听|bind(?:s)?|listen(?:s)?)[\x60\s:=：在]+(?:on )?:\d{2,5}\b',
        re.IGNORECASE,
    ),
    'algorithm_or_experiment_spec': re.compile(
        r'(?:(?:\b(?:loss|objective)\b|损失函数)[\s:：\x60$]*(?:[A-Za-z_][\w_]*[ \t]*)?'
        r'[=＝][ \t]*[^，。;；\n]+|(?:学习率|learning.rate|batch[_ -]size|批大小)[\x60 \t:：=＝为]+\d)'
        r'|(?:规则模拟器|编码器|模型架构|规则引擎)[^。；\n]{0,45}(?:用|采用|使用|实现为|建设为)'
        r'[^。；\n]{0,24}(?:C\+\+|CUDA|PyTorch|规则\s*AST)'
        r'|(?:评测|评分|战损|得分|指标)[^。；\n]{0,22}(?:定义为|按[^。；\n]{0,14}计算)'
        r'[^。；\n]{0,26}(?:归一化|加权|分母|分子|平均值|净战损)',
        re.IGNORECASE,
    ),
}


def project_detail_reasons(text: str) -> list[str]:
    """Identify obvious literal project details, not all possible project decisions."""
    return [reason for reason, marker in _MARKERS.items() if marker.search(text)]


def scan_hot(hot: dict) -> list[dict]:
    """Read-only leads for review, including single blocks in non-fragmented layers."""
    layers = [('global', None, hot.get('global', []))]
    layers.extend(('tag', tag, spec['blocks']) for tag, spec in sorted(hot.get('tags', {}).items()))
    layers.extend(('channel', channel, blocks) for channel, blocks in sorted(hot.get('channels', {}).items()))
    return [
        {'scope': scope, 'target': target, 'id': block['id'], 'reasons': reasons}
        for scope, target, blocks in layers for block in blocks
        if (reasons := project_detail_reasons(block['text']))
    ]
