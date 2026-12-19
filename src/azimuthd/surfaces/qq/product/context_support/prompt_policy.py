from __future__ import annotations

from dataclasses import dataclass
from importlib.resources import files
import json
from typing import Mapping


CONTROLLER_CONTEXT_HEADER = "CONTROLLER_TASK_CONTEXT_V1"
ASSISTANT_OUTPUT_AUTO_RESOURCE = "assistant-output-auto.md"
QQ_VISIBLE_OUTPUT_RESOURCE = "qq-visible-output.md"
PRIVATE_SAFETY_RESOURCE = "private-safety.md"
TASK_LIFECYCLE_RESOURCE = "task-lifecycle.md"


@dataclass(frozen=True)
class CodexPromptPolicy:
    developer_instructions: str
    base_instructions: str | None = None

    @property
    def identity(self) -> str:
        """The complete stable developer text is the policy identity."""
        if self.base_instructions is None:
            return self.developer_instructions
        return json.dumps([self.developer_instructions, self.base_instructions], ensure_ascii=False)


def _resource(name: str, resources: Mapping[str, str] | None = None) -> str:
    if resources is not None:
        return resources[name].strip()
    return (
        files('azimuthd.surfaces.qq.product.context_support')
        .joinpath("policies", name)
        .read_text(encoding="utf-8")
        .strip()
    )


def _task_lifecycle(resources=None) -> str:
    return _resource(TASK_LIFECYCLE_RESOURCE, resources)


QQ_VISIBLE_OUTPUT_POLICY = _resource(QQ_VISIBLE_OUTPUT_RESOURCE)


def _with_qq_visible_output(text: str, resources=None) -> str:
    return f"{text.strip()}\n\n{_resource(QQ_VISIBLE_OUTPUT_RESOURCE, resources)}"


def _with_private_safety(text: str, resources=None) -> str:
    return text.replace(
        "@@PRIVATE_SAFETY_POLICY@@", _resource(PRIVATE_SAFETY_RESOURCE, resources)
    )


def _with_private_task_lifecycle(text: str, resources=None) -> str:
    return text.replace(
        "@@PRIVATE_TASK_LIFECYCLE@@",
        f"私有任务生命周期：\n{_resource('private-task-lifecycle.md', resources)}",
    )


def private_codex_policy(
    *, auto_project_assistant_outputs: bool = False,
    resources: Mapping[str, str] | None = None,
    base_instructions: str | None = None,
) -> CodexPromptPolicy:
    text = _resource("private.md", resources)
    text = _with_private_safety(text, resources)
    text = _with_private_task_lifecycle(text, resources)
    text = _with_qq_visible_output(text, resources)
    if auto_project_assistant_outputs:
        text = f"{text}\n\n{_resource(ASSISTANT_OUTPUT_AUTO_RESOURCE, resources)}"
    return CodexPromptPolicy(text, base_instructions)


def autonomous_schedule_policy(resources: Mapping[str, str] | None = None) -> str:
    return _resource("autonomous-scheduling.md", resources)


def scheduled_codex_policy(
    *, resources: Mapping[str, str] | None = None,
    base_instructions: str | None = None,
    autonomous_scheduling: bool = False,
    maestro_enabled: bool = False,
) -> CodexPromptPolicy:
    del maestro_enabled
    text = _resource("scheduled.md", resources)
    text = _with_private_safety(text, resources)
    text = _with_private_task_lifecycle(text, resources)
    text = _with_qq_visible_output(text, resources)
    if autonomous_scheduling:
        text += "\n\n" + autonomous_schedule_policy(resources)
    return CodexPromptPolicy(text, base_instructions)


def public_codex_policy(
    *, service_ingress_available: bool, contextual_social_replies: bool,
    resources: Mapping[str, str] | None = None,
    base_instructions: str | None = None,
    member_context_enabled: bool = False,
    profiles_v1: bool = False,
    active_participation_enabled: bool = False,
    autonomous_scheduling: bool = False,
    auto_project_assistant_outputs: bool = False,
    maestro_enabled: bool = False,
) -> CodexPromptPolicy:
    del maestro_enabled
    ingress = (
        "已安装 Skill 可按自身说明使用统一服务发布入口；发布只提供连接能力，不扩大用户授权。"
        if service_ingress_available
        else "不要使用通用 shell 网络命令访问其它主机或未发布服务。"
    )
    social = (
        "可按语境选择纯文字、reaction、猫图或组合；正常问题保留必要文字，避免机械触发。"
        if contextual_social_replies
        else "保持自然、直接的 QQ 对话形式。"
    )
    lifecycle = _task_lifecycle(resources) if not auto_project_assistant_outputs else ""
    text = _with_qq_visible_output(
        _resource("public.md", resources)
        .replace("@@CONTEXT_HEADER@@", CONTROLLER_CONTEXT_HEADER)
        .replace("@@INGRESS_POLICY@@", ingress)
        .replace("@@SOCIAL_POLICY@@", social)
        .replace("@@TASK_LIFECYCLE_POLICY@@", lifecycle),
        resources,
    )
    if auto_project_assistant_outputs:
        text = f"{text}\n\n{_resource(ASSISTANT_OUTPUT_AUTO_RESOURCE, resources)}"
    if autonomous_scheduling:
        text += "\n\n" + autonomous_schedule_policy(resources)
    if active_participation_enabled:
        text = f"{text}\n\n{_resource('group-observation.md', resources)}"
    if member_context_enabled:
        memory_policy = "group-profiles-v1.md" if profiles_v1 else "group-member-memory.md"
        text = f"{text}\n\n{_resource(memory_policy, resources)}"
    return CodexPromptPolicy(text, base_instructions)


def workspace_guidance(*, public: bool, service_ingress: bool) -> str:
    guidance = _resource("workspace-public.md" if public else "workspace-private.md")
    if not service_ingress:
        return guidance + "\n"
    if public:
        guidance = guidance.replace(
            "- Shell network access is disabled. Codex web search may be used for public investigation.",
            "- General shell network access is disabled. Installed service-owned Skills may use the single published-service ingress; publication is connectivity, not user authorization. Codex web search may be used for public investigation.",
        ).replace(
            "Do not use curl, `im_send`, CQ codes, local-file URLs, or caller-supplied group/source/sender targets.",
            "Use network commands only as documented by an installed Skill and only through the published-service ingress; file delivery uses only the current Cortex task API (/v1/send) with the current task context; other message delivery, another host, and service discovery remain outside this network allowance. Do not use `im_send`, CQ codes, local-file URLs, or caller-supplied group/source/sender targets.",
        )
    return guidance + "\n"


WORKSPACE_GUIDANCE = _resource("workspace-private.md") + "\n"
PUBLIC_WORKSPACE_GUIDANCE = _resource("workspace-public.md") + "\n"
