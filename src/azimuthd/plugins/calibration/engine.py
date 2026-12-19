"""Serializable calibration dialogue; no platform or storage dependencies."""
from dataclasses import asdict, dataclass, field, replace
import json

from azimuthd.plugins.calibration.overlay import compile_entry, compile_profile, summarize
from azimuthd.plugins.calibration.schema import CALIBRATOR, MAX_ROUNDS, answer_signal, decode, deferred_axes, examine, render_question

CONFIRM = {"确认", "保存", "confirm", "save"}
CANCEL = {"取消", "放弃", "cancel"}


@dataclass
class Dialogue:
    history: list = field(default_factory=list)
    covered: list = field(default_factory=list)
    question: dict | None = None
    draft: dict | None = None
    proposal: dict | None = None

    def serialize(self):
        return asdict(self)

    def render(self):
        if self.draft:
            return (summarize(self.draft["audience_overlay"], confirm=True)
                    + "\n回复「确认」或「保存」应用；回复「取消」放弃。")
        return render_question(self.question)

    async def advance(self, call, reply=None):
        history, covered = list(self.history), set(self.covered)
        revising = self.draft is not None
        if reply is not None:
            axis = "revision" if revising else self.question["axis"]
            row = {"axis": axis, "answer": reply}
            if not revising:
                row["question"] = render_question(self.question)
                letter = reply.strip().upper().rstrip(".、．")
                if letter in list("ABC")[:len(self.question["options"])]:
                    row["selected_option"] = self.question["options"]["ABC".index(letter)]
            history.append(row)
        must_finish = revising or len(history) >= MAX_ROUNDS or (
            len(history) >= 3 and all(answer_signal(r["answer"]) == "deferred" for r in history[-2:]))
        request = {"dialogue": history, "answered_turns": len(history), "previously_covered": sorted(covered),
                   "deferred_axes": sorted(deferred_axes(history) - {"revision"}), "must_finish": must_finish}
        if revising:
            request["previous_draft"] = self.proposal
        for _ in range(3):
            output = await call(CALIBRATOR, json.dumps(request, ensure_ascii=False))
            try:
                step = decode(output)
                examine(step, history, covered, must_finish=must_finish)
            except (ValueError, TypeError, KeyError) as exc:
                request["previous_validation_error"] = str(exc)
                continue
            if step["kind"] == "finish":
                supplied = step["audience_profile"]
                draft = compile_entry(compile_profile(supplied, history))
                return replace(self, history=history, question=None, draft=draft, proposal=supplied)
            return replace(self, history=history, covered=sorted(covered | set(step["covered"])), question=step)
        raise ValueError("连续三次未满足校准协议，请重试。")
