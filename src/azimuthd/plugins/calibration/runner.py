"""Calibration's local model fixture and selection of Core structured inference."""
import json

from azimuthd.core.edge.ports.structured_transport import structured_runner

HARNESSES = ("mock", "dsh", "codex", "agy")


def selection(cfg, harness=None, model=None):
    backend = harness or cfg.get("preferred_harness") or "mock"
    if backend not in HARNESSES:
        raise ValueError(f"unsupported calibration harness: {backend}")
    route = (cfg.get("harnesses") or {}).get(backend) or {}
    effective = {**cfg}
    if backend != cfg.get("preferred_harness", backend):
        for key in ("model", "provider", "effort"):
            effective.pop(key, None)
    for key, value in route.items():
        effective.setdefault(key, value)
    effective["executable"] = route.get("executable") or effective.get(f"{backend}_executable")
    effective["environment"] = {**(cfg.get("environment") or {}), **(route.get("environment") or {})}
    return backend, model or effective.get("model"), effective


def _mock(prompt):
    req = json.loads(prompt)
    history = req["dialogue"]
    questions = [
        ("explanation_intent", "交摘要时，你想看多详细？", ["直接给摘要", "加一句白话理由", "附逻辑和验证"],
         ["none", "plain_why", "technical_detail"]),
        ("error_framing", "卡住时，希望我怎么汇报？", ["只说怎么继续", "加一句白话原因", "附相关诊断"],
         ["action_only", "plain_cause_action", "raw_diagnostic"]),
        ("probing", "可逆的小事，你希望我怎么开始？", ["先给可改初稿", "有重大取舍才先问", "带建议先对齐"],
         ["draft_first", "high_rework_only", "ask_first"]),
    ]
    if not req["must_finish"] and len(history) < len(questions):
        axis, scene, options, _ = questions[len(history)]
        return {"kind": "ask", "axis": axis, "scene": scene, "options": options, "covered": []}
    profile = dict(req.get("previous_draft", {}))
    for i, row in enumerate(history, 1):
        for axis, _, options, values in questions:
            if row["axis"] == axis and row.get("selected_option") in options:
                value = values[options.index(row["selected_option"])]
                profile[axis] = [{"when": "default", "value": value, "behavior": options[options.index(row["selected_option"])], "turn": i}]
    if history[-1]["axis"] == "revision":
        answer = history[-1]["answer"]
        for axis, expressions in (("presentation_order", {"先给背景": "context_first", "先给结果": "result_first"}),
                                  ("error_framing", {"只说怎么继续": "action_only", "加一句白话原因": "plain_cause_action"})):
            for expression, value in expressions.items():
                if expression in answer:
                    profile[axis] = [{"when": "default", "value": value, "behavior": expression, "turn": len(history)}]
    return {"kind": "finish", "confirmation_card_zh": "候选表达偏好", "audience_profile": profile}


def build_runner(cfg, *, harness=None, model=None):
    backend, chosen, settings = selection(cfg, harness, model)
    if backend == "mock":
        async def call(system, prompt):
            return json.dumps(_mock(prompt), ensure_ascii=False)
        return call
    return structured_runner(backend, chosen, settings)
