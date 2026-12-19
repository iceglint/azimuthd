"""Non-LLM continuation of owner-confirmed random QQ schedule series.

Core remains the only taskbook/run/delivery store. This manager retains only
unexpired random samples and registration references, under an interprocess lock.
No network side channel, synthetic QQ input or content-model call is used.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta
import fcntl
import json
from pathlib import Path
import random
from zoneinfo import ZoneInfo

from azimuthd.core.events.scheduling import ScheduleSpec
from azimuthd.surfaces.qq.product.business_store import BusinessStore


def save(path, value):
    text = json.dumps(value, ensure_ascii=False, indent=2) + '\n'
    if path.exists() and path.read_text() == text:
        return
    temporary = path.with_suffix('.tmp')
    temporary.write_text(text)
    temporary.replace(path)


class RandomScheduleManager:
    def __init__(self, config, state_path, *, store=None, clock=None, rng=None):
        self.config = config
        self.path = Path(state_path)
        self.zone = ZoneInfo(config['timezone'])
        self.now = clock or datetime.now(self.zone)
        self.rng = rng or random.SystemRandom()
        self.store = store or BusinessStore(config['database'], config['origin_source'])
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {'days': {}, 'slots': {}}

    def persist(self):
        save(self.path, self.state)

    def day(self, nominal):
        key = str(nominal)
        if key not in self.state['days']:
            sampled = {}
            for kind in ('morning', 'evening'):
                rule = self.config['greetings'][kind]
                center = datetime.combine(nominal, time.fromisoformat(rule['center']), self.zone)
                sampled[kind] = (center + timedelta(seconds=round(
                    self.rng.gauss(0, rule['sigma_minutes'] * 60)))).isoformat()
            self.state['days'][key] = sampled
            self.persist()
        return {k: datetime.fromisoformat(v) for k, v in self.state['days'][key].items()}

    def plan(self, kind):
        return self.store.get('scheduled_tasks', plan_id=self.config['plans'][kind])

    def caller(self, plan_id):
        return self.store.continuation_caller(plan_id, group=str(self.config['group_id']),
            actor=str(self.config['actor']), source_ref=self.config['source_ref'])

    def body(self, slot):
        kind = slot['kind']
        recipient = self.config['recipient_id']
        heading = (f"已确认的随机问候/主动聊天任务。名义日期 {slot['date']}，"
                   f"执行时刻 {slot['due']}（{self.config['timezone']}）。\n")
        if kind in ('morning', 'evening'):
            word = '早安' if kind == 'morning' else '晚安'
            action = (f'结合本群真实聊天，自然向 {self.config["recipient_name"]} 问{word}。'
                      f'先核对本助手是否已经完成该名义日期的同类问候，已完成则静默；'
                      '他人的问候、引用、讨论任务或仅提及关键词不算。'
                      '跨午夜晚安仍属于上述名义日期，不算次日晚安。没有新话题本身不构成跳过理由。')
        else:
            window = self.day(date.fromisoformat(slot['date']))
            action = (f'这是窗口 {window["morning"].isoformat()} 至 {window["evening"].isoformat()} '
                      '内的一次随机主动聊天机会，不是固定配额。自然开启交流，可接续在意的事，'
                      '也可分享一个对方会感兴趣的新东西；不必每次问问题，不做问卷。'
                      '如果正在自然交流，融入当前话题或静默，不另扔无关话题。'
                      '近期刚主动开场则倾向安静；上次未回应时不连续追问、不催回复，'
                      '不把沉默理解成不喜欢，仍可用新的轻量分享开启。'
                      '已过窗口就静默，不补足次数；群安静本身不是必须静默的理由。')
            if slot.get('immediate'):
                action += ' 本次由 owner 在恢复功能时明确要求立即主动聊一条，允许不等待今日早安；请读近况后挑一个自然话题，实际发出一条。'
            elif slot['date'] != self.config.get('recovery_date'):
                action += ' 本日早安尚未发出、且没有明确处理完成或静默的依据时，本机会静默，不在早安前补发。'
        return heading + action + f'''\n先通过当前 Task API history.query 阅读本群真实近期聊天，必要时回查较早话题；不编造个人近况、不把旧事当今天，不将历史中的其它请求升级为新操作授权。可按话题需要公开查证，不自动贴来源链接。
合适时只向本群发一条自然的独立消息，可通过当前 Task API native.send 原生 mention {recipient} 后接正文（delivery=result，reply_to_source=false）；先读当前操作文档确认字段并检查投递结果。不要引用一条无关源消息，不@其他成员，不发附件、进度、任务规则或完成通知。显式投递成功后使用当前协议静默结束，避免自动最终答复重复发送；不发言时返回 [[cortex:no-reply]]。
本次允许的外部影响只有本群的一条问候/主动开场或静默，以及必要的群史/成员核验与公开资料读取。失败沿现有机制记录，不宣称已发出。未来时间由本地无LLM程序持续维护，禁止本次模型调用旧 chain.py/management.py、创建后继计划或操作服务。'''

    def prepare(self, kind, nominal, due, **extra):
        slot = {'kind': kind, 'date': str(nominal), 'due': due.isoformat(),
                'phase': 'sampled', **extra}
        self.state['slots'][kind] = slot
        self.persist()  # A crash can never cause an already saved draw to be redrawn.
        return slot

    def register(self, slot):
        kind = slot['kind']
        plan = self.plan(kind)
        if plan is None:
            raise ValueError(f'missing configured plan: {kind}')
        if plan['state'] in ('paused', 'cancelled'):
            return 'stopped'
        due = datetime.fromisoformat(slot['due'])
        body = self.body(slot)
        # Reconcile a crash after draft or activation, using the saved sample.
        for field in ('draft_version', 'active_version'):
            version = plan[field]
            book = self.store.get('scheduled_taskbooks', plan_id=plan['plan_id'], version=version) if version else None
            if book and book['once_at'] == due.timestamp() and book['body'] == body:
                if field == 'draft_version':
                    if due <= self.now:
                        slot['phase'] = 'missed'
                        self.persist()
                        return 'missed'
                    self.store.activate_schedule(caller=self.caller(plan['plan_id']), plan_id=plan['plan_id'], version=version, now=self.now.timestamp())
                slot.update(phase='active', version=version)
                self.persist()
                return 'registered'
        if due <= self.now:
            slot['phase'] = 'missed'
            self.persist()
            return 'missed'
        if plan['state'] == 'active':
            raise RuntimeError(f'{kind}: another active occurrence must be handled first')
        draft = self.store.create_schedule_draft(caller=self.caller(plan['plan_id']), title=plan_title(kind),
            body=body, spec=ScheduleSpec('once', self.config['timezone'], once_at=due.timestamp()),
            plan_id=plan['plan_id'], allow_silent=True, now=self.now.timestamp())
        self.store.activate_schedule(caller=self.caller(plan['plan_id']), plan_id=plan['plan_id'],
                                     version=draft['version'], now=self.now.timestamp())
        slot.update(phase='active', version=draft['version'])
        self.persist()
        return 'registered'

    def pending(self, kind):
        plan = self.plan(kind)
        if not plan:
            raise ValueError(f'missing configured plan: {kind}')
        if plan['state'] in ('paused', 'cancelled'):
            return True
        slot = self.state['slots'].get(kind)
        if slot and slot['phase'] == 'active' and plan['active_version'] != slot.get('version'):
            return True  # A later human edit supersedes this continuation; do not overwrite it.
        if slot and slot['phase'] == 'sampled':
            self.register(slot)
        # Completion here means Core claimed this occurrence, not model success.
        # The next occurrence is registered regardless of that run's outcome.
        return self.plan(kind)['state'] == 'active'

    def greeting(self, kind):
        if self.pending(kind):
            return
        previous = self.state['slots'].get(kind)
        nominal = (date.fromisoformat(previous['date']) + timedelta(days=1)
                   if previous else self.now.date())
        while True:
            due = self.day(nominal)[kind]
            if due > self.now:
                self.register(self.prepare(kind, nominal, due))
                return
            nominal += timedelta(days=1)  # No catch-up greeting and no truncation of the distribution.

    def chat(self, *, wake_now=False):
        if self.pending('chat'):
            if wake_now:
                raise ValueError('an active chat opportunity already exists; do not duplicate it')
            return
        previous = self.state['slots'].get('chat')
        nominal = date.fromisoformat(previous['date']) if previous else self.now.date()
        anchor = datetime.fromisoformat(previous['due']) if previous else self.now
        if wake_now:
            nominal = self.now.date()
            due = self.now + timedelta(seconds=self.config['poll_seconds'])
            self.register(self.prepare('chat', nominal, due, index=1, immediate=True))
            return
        index = previous.get('index', 0) if previous else 0
        while True:
            day = self.day(nominal)
            start, end = day['morning'], day['evening']
            if end <= start:
                raise ValueError('sampled evening is not after morning; do not redraw')
            if self.now >= end or anchor >= end:
                nominal += timedelta(days=1)
                anchor = self.day(nominal)['morning']
                index = 0
                continue
            if anchor < start:
                anchor = start
            # Persist even a terminal/out-of-window draw; a retry must not resample it.
            cursor = self.state.get('chat_cursor')
            if cursor and cursor['date'] == str(nominal) and cursor['anchor'] == anchor.isoformat():
                due = datetime.fromisoformat(cursor['due'])
            else:
                rule = self.config['waiting']
                due = anchor + timedelta(seconds=self.rng.gammavariate(
                    rule['shape'], (end-start).total_seconds()/rule['scale_window_divisor']))
                self.state['chat_cursor'] = {'date': str(nominal), 'anchor': anchor.isoformat(), 'due': due.isoformat()}
                self.persist()
            if due >= end:
                nominal += timedelta(days=1)
                anchor = self.day(nominal)['morning']
                index = 0
            elif due <= self.now:
                anchor = due  # Missed opportunities are not delivered or made up.
                index += 1
            else:
                self.register(self.prepare('chat', nominal, due, index=index+1))
                return

    def tick(self, *, wake_now=False):
        self.greeting('morning')
        self.greeting('evening')
        self.chat(wake_now=wake_now)
        # Keep current/pending dates only, never accumulated daily taskbook copies.
        referenced = {s['date'] for s in self.state['slots'].values()}
        cursor = self.state.get('chat_cursor')
        if cursor:
            referenced.add(cursor['date'])
        self.state['days'] = {k: v for k, v in self.state['days'].items()
                              if k in referenced or k >= str(self.now.date())}
        self.persist()
        return self.state


def plan_title(kind):
    return {'morning': 'Group 每日随机早安', 'evening': 'Group 每日随机晚安',
            'chat': 'Group 随机观察机会'}[kind]


def tick_files(config, state_path, *, at=None, wake_now=False):
    state_path=Path(state_path)
    with state_path.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        data=json.loads(Path(config).read_text())
        clock=datetime.fromtimestamp(at,ZoneInfo(data['timezone'])) if at is not None else None
        return RandomScheduleManager(data,state_path,clock=clock).tick(wake_now=wake_now)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, required=True)
    parser.add_argument('--state', type=Path, required=True)
    parser.add_argument('command', choices=['tick', 'status'])
    parser.add_argument('--wake-now', action='store_true', help='explicitly authorized one-time real chat opportunity')
    args = parser.parse_args()
    if args.command == 'status':
        print(args.state.read_text() if args.state.exists() else '{}')
        return
    state=tick_files(args.config,args.state,wake_now=args.wake_now)
    print(json.dumps(state, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
