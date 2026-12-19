"""Causal, offline/online rule kernel for the interaction telemetry audit (stdlib only)."""
from collections import defaultdict, deque
from dataclasses import dataclass
import re
import unicodedata

FOLLOW_SECONDS = 120
POLL_SECONDS = 45 * 60
MIN_GAP = 90
POLL_MIN = 3
ACTIVE_SECONDS = POLL_SECONDS
RULE_VERSION = "1.1"
CONFIRM = re.compile(r"(?:好(?:的|嘞|啊)?|行|嗯+|收到|可以|没问题|明白|知道了|ok(?:ay)?|yes|1|继续|谢谢|多谢|辛苦了|确认|同意|对|是)[!！。~～，,.\s]*$", re.I)
TASK = re.compile(r"\b(r0*\d{1,3})\b|第\s*(\d{1,3}|[一二三四五六七八九十两]{1,3})\s*轮|(?<![一首])首轮|\b(?:job|run|task)\s*(?:[:#=]|\bid\s*[:=])\s*([\w.-]+)", re.I|re.ASCII)
POLL = {
    "sample": re.compile(r"(?:抽|挑|找|给|看|贴|发|再(?:来|取)).{0,16}(?:败局|负场|败场|样本|典型案例|失败日志)|(?:败局|负场|败场|样本|日志).{0,9}(?:呢|在哪|发了|给我)"),
    "progress": re.compile(r"(?:进展|进度|推进情况|跑得怎么样|跑到哪|现在怎样|现在怎么样|做到哪|到哪[一了]|到第几|还要多久|什么时候(?:好|结束|跑完|完成)|(?:完成|结束|跑完|跑起来|上线|修好|修完|部署|恢复)(?:了[吗没么]|了吗|没有|没[？?]?)|(?:多少|几)(?:步|局|轮)了|\b(?:status|progress|eta|how far|is it done)\b)", re.I),
    "outcome": re.compile(r"(?:完场|完赛|训练更新|更新步数|显存峰值|胜率|胜负|净(?:战损|掉血)|几胜几负|吞吐|耗时|跑了多少|跑出结果)"),
}
STATE = re.compile(r"已(?:开跑|开工|封轮|封存|完赛|跑完|提交|完成|恢复|回收|验证|通过|生效|送达|开始|进入)|仍(?:在|未)|正在(?:跑|采|训练|执行|构建|部署|处理)|截至\s*(?:\d|目前)|\d+\s*/\s*\d+\s*(?:场|局|个|步|项)|(?:status|progress):|(?:\d+|[一二三四五六七八九十])\s*(?:胜|个优化器步)", re.I)
RUNNING = re.compile(r"已(?:经)?(?:在.{0,12})?(?:开跑|开始(?:采集|训练|执行)|进入(?:训练|采集|运行))|开始(?:采集|训练)|正在(?:采|训练|跑|执行|构建|部署|更新)|仍在(?:采|跑|训练|执行|进行)|(?:继续跑|记录仍更新|在原.{0,12}实机生效|尚在运行|进行中)|\b(?:running|in progress)\b", re.I)
ENDED = re.compile(r"(?:已(?:正式)?封(?:轮|存)|已回收(?:并|通过)|训练(?:已)?完成|(?:整轮|作业|任务)(?:已)?(?:完成|结束)|(?:已(?:经)?)(?:终止|取消|停跑)|\b(?:finished|cancelled)\b)", re.I)
FUTURE = re.compile(r"尚未(?:启动|提交)|还没(?:启动|提交)|待(?:启动|提交)|计划(?:启动|提交)|(?:才|再|后会)(?:启动|提交)|将(?:从|在|于)|预计.{0,15}(?:封存|完成|开跑)")
NEW_PLAN = re.compile(r"^(?:请(?:你|帮我)?\s*)?(?:新增|另开|新开|另外|换个话题|接下来|下一个|下一轮|如果|假设|设计|实现|重构|要不要|能否|是不是|为什么)|(?:改(?:为|成|到)|提到\s*\d|提高到|改一下|怎么(?:实现|设计)|是否(?:应该|需要|可以)|可能性)", re.I)
GENERIC = re.compile(r"(?:现在|目前|当前|这个|这轮|本轮)?(?:的)?(?:进度|进展|情况|状态|完场情况|完赛情况|训练更新情况|更新情况|显存峰值|跑得怎么样|到哪了|怎么样|如何|还多久|跑完了[吗没]|完成了吗|status|progress|eta)(?:如何|怎样|呢|多少|了吗|了没|了没有)?[？?。.!！\s]*$", re.I)
CLAUSE = re.compile(r"[，,。；;\n]+")
MENTION = re.compile(r"^\s*(?:(?:<@[^>]+>|@\d+|\[(?:成功)?语音转写\])\s*[,，:： ]*)+")

@dataclass(slots=True)
class Event:
    at: float
    sid: str
    id: str
    kind: str
    text: str
    actor: str = ""
    background: bool = False
    channel: str = ""
    source: str = ""


def clean(text):
    return MENTION.sub("", unicodedata.normalize("NFKC", text)).strip()


def task_keys(text):
    keys = set()
    digits = {c: i for i, c in enumerate("零一二三四五六七八九")}
    digits["两"] = 2
    for m in TASK.finditer(text):
        run, num, name = m.groups()
        if name:
            keys.add("job:" + name.lower())
        elif run:
            keys.add("round:" + str(int(run[1:])))
        else:
            if not num:
                n = 1
            elif num.isdigit():
                n = int(num)
            elif "十" in num:
                lead, tail = num.split("十", 1)
                n = digits.get(lead, 1) * 10 + digits.get(tail, 0)
            else:
                n = digits.get(num)
            if n is not None:
                keys.add("round:" + str(n))
    return keys


def query(text):
    t = clean(text)
    intents = {key for key, pattern in POLL.items() if pattern.search(t)}
    # Query form, not merely a mention of progress in an implementation request.
    if not t:
        return set(), "empty"
    if CONFIRM.fullmatch(t):
        return set(), "confirm"
    if not intents:
        return set(), "other"
    if len(t) > 160 or NEW_PLAN.search(t):
        return set(), "statusish_rejected"
    parts = [c.strip(" !！?？。") for c in CLAUSE.split(t) if c.strip(" !！?？。")]
    short_label = all(len(c) <= 32 and any(POLL[k].search(c) for k in intents) for c in parts)
    if short_label or (re.search(r"[？?]|(?:怎么样|如何|多少|在哪|了没|了吗|呢)$", t) and len(t) <= 100):
        return intents, "query"
    return set(), "statusish_rejected"


def status_update(e):
    return bool(STATE.search(e.text[:600]) and (e.background or (
        RUNNING.search(e.text[:360]) or re.search(r"截至\s*(?:\d|目前)|^\s*\[?(?:进度更新|阶段汇报|进展更新|status update)", e.text[:360], re.I)
    )))


def reported_tasks(text):
    return {key for clause in CLAUSE.split(text[:600])
            if not FUTURE.search(clause) and (STATE.search(clause) or RUNNING.search(clause))
            for key in task_keys(clause)}


def activity(e, active):
    # Explicit subject attached to the clause containing a running/terminal observation.
    # Do not treat a mentioned future round, or one explained in a technical answer, as live.
    t = e.text[:800]
    if e.kind != "c2c" and not status_update(e):
        return
    inherited = set()
    for clause in CLAUSE.split(t):
        keys = task_keys(clause)
        if keys and not re.search(r"(?:从|比|相比|优于|相对)\s*(?:第|r\d)", clause, re.I):
            inherited = keys
        elif keys:
            # Referencing the preceding round's checkpoint is not a current subject.
            continue
        if len(inherited) != 1 or FUTURE.search(clause):
            continue
        key, = inherited
        if ENDED.search(clause):
            active.pop(key, None)
        elif RUNNING.search(clause):
            active[key] = e.at


def classify(events):
    """Return (eligible outgoing IDs, decision records). One session, causal time order."""
    previous = None
    active = {}
    history = defaultdict(deque)
    eligible = set()
    decisions = []
    last_user = {}
    for e in events:
        if e.kind in {"reply", "c2c"}:
            activity(e, active)
            if e.kind == "reply":
                previous = e
                if status_update(e):
                    eligible.add(e.id)
            continue
        if e.kind != "user":
            continue
        active = {key: at for key, at in active.items() if at >= e.at - ACTIVE_SECONDS}
        intents, reason = query(e.text)
        keys = task_keys(clean(e.text)) if intents else set()
        reason_poll = reason
        task = None
        prev_user_gap = e.at - last_user[e.actor] if e.actor in last_user else None
        last_user[e.actor] = e.at
        near = previous and 0 < e.at - previous.at <= FOLLOW_SECONDS
        if intents:
            generic = all(
                GENERIC.fullmatch(c.strip()) or POLL["sample"].search(c)
                for c in CLAUSE.split(clean(e.text)) if c.strip()
            )
            if len(keys) == 1 and keys <= active.keys():
                task, = keys
            elif not keys and len(active) == 1 and generic:
                task, = active
            else:
                reason_poll = "ambiguous_candidate" if (len(active) > 1 or len(keys) > 1) else "unbound_query"
        matched = []
        gap = None
        if task:
            q = history[(e.actor, task)]
            while q and q[0][0].at < e.at - POLL_SECONDS:
                q.popleft()
            # One burst anchored at its first query: days/windows never merge two actors.
            if q and e.at - q[-1][0].at < MIN_GAP:
                reason_poll = "burst"
            else:
                if q:
                    gap = e.at - q[-1][0].at
                q.append((e, intents))
                # Distinct information dimensions cannot manufacture a three-query streak.
                for k in sorted(intents):
                    same = [other for other, dims in q if k in dims]
                    if len(same) >= POLL_MIN:
                        matched = same
                        gap = e.at - same[-2].at
                        break
                reason_poll = "repeated_polling" if matched else "below_poll_threshold"
        reason_post = reason
        if near and intents:
            pkeys = reported_tasks(previous.text)
            if not status_update(previous):
                reason_post = "previous_not_update"
            elif keys:
                if keys <= pkeys and len(keys) == 1:
                    reason_post = "post_update_followup"
                else:
                    reason_post = "different_or_unknown_topic"
            elif task and task in pkeys and len(pkeys & active.keys()) == 1:
                reason_post = "post_update_followup"
            else:
                reason_post = "different_or_unknown_topic"
        elif intents:
            reason_post = "no_recent_visible"
        decisions.append({
            "event": e, "post": reason_post, "poll": reason_poll, "intents": sorted(intents),
            "task": task, "active": sorted(active), "previous": previous if near else None,
            "gap_s": gap, "previous_user_gap_s": prev_user_gap, "poll_items": [x.id for x in matched],
        })
    return eligible, decisions


ADMIN = re.compile(r"^(?:incident|thread-runtime|control|tool-oom|mem-pressure|fallback-notice|worker-lost|pref-change|turn-error|dreaming-quota-skip|learning-feed):")
INTERNAL = re.compile(r"^\s*(?:\[Verified Cortex inter-agent message|\[\[cortex:no-reply\]\])")

def text_parts(parts):
    return "\n".join(p.get("text", "") for p in parts if p.get("kind") in ("text", "markdown")
                     and p.get("text") and not INTERNAL.match(p["text"])).strip()


def visible_at(updated, receipts):
    """Require provider-confirmed, non-hidden delivery; use the latest completion clock."""
    receipts = [r for r in receipts if r.get("confirmed") is True and not r.get("hidden")]
    sent = [float(r["sent_at"]) for r in receipts if isinstance(r.get("sent_at"), (int, float))]
    if not sent:
        return None
    native = [float(m["ts"]) for r in receipts for m in r.get("messages", ())
              if isinstance(m, dict) and re.fullmatch(r"\d{10}\.\d+", str(m.get("ts", "")))]
    return max(*sent, *native, updated)
