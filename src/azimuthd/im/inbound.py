"""Shared custody-first boundary for IM event adapters."""
from __future__ import annotations

from hashlib import sha256
import inspect
from pathlib import Path

from azimuthd.core.contracts import IngressContext, MessageRequest, Part, Target
from .archive import Archive, ArchiveEvent


class Inbound:
    """Archive every accepted event and route only admitted new messages."""

    def __init__(self, messages, *, archive_for=None, should_reply=None, resolve_session=None, submit=None):
        self.messages = messages
        self.archive_for = archive_for or (lambda target: None)
        self.should_reply = should_reply or (lambda target, event, admission: True)
        self.resolve_session = resolve_session
        self.submit = submit

    @classmethod
    def for_store(cls, ingress, store, *, should_reply=None):
        """Use one private archive database per Surface target."""
        from tempfile import TemporaryDirectory

        temporary = TemporaryDirectory(prefix='azimuthd-im-archive-') if store.path == ':memory:' else None
        state = Path(store.path).resolve().parent / 'im-archive'

        def archive_for(target):
            identity = f'{target.platform}\0{target.channel}'.encode()
            name = sha256(identity).hexdigest() + '.sqlite3'
            directory = Path(temporary.name) if temporary else state
            return Archive(directory / name)

        return cls(ingress.messages, archive_for=archive_for, should_reply=should_reply,
                   resolve_session=ingress.resolve, submit=ingress.submit)

    def existing(self, source_key, *, actor=None):
        """Debounce transport replays using durable identity, across restarts."""
        query = 'SELECT item_id,session_id FROM inbox WHERE source_key=?'
        values = [source_key]
        if actor is not None:
            query += ' AND actor=?'
            values.append(actor)
        return self.messages.store.db.execute(query + ' ORDER BY created LIMIT 1', values).fetchone()

    def _archive(self, target) -> Archive:
        return self.archive_for(Target(target.platform, target.channel))

    def archive_only(self, target, event: ArchiveEvent):
        """Persist late updates and media preparation without creating a turn."""
        archive = self._archive(target)
        if archive is not None:
            archive.append(event)

    async def receive(self, target, event: ArchiveEvent, *, actor, admission, parts=(), references=(),
                      author_input=None, mode=None, session=None, raw=None, text=None):
        self.archive_only(target, event)
        if event.kind != 'message_new' or not self.should_reply(target, event, admission):
            return None
        text = event.body if text is None else text
        if self.submit:
            result = await self.submit(MessageRequest(
                target=target, session_id=session.session_id if session else None,
                parts=((Part('text', text=text),) if text else ()) + tuple(parts),
                references=references, mode=mode), context=IngressContext(
                    source_key=event.event_key, actor=actor, source_context=admission,
                    author_input=author_input), session=session)
            return result.item_id
        if session is None and self.resolve_session:
            session = self.resolve_session(target)
            if inspect.isawaitable(session):
                session = await session
        return await self.messages.accept(
            platform=target.platform,
            channel=target.channel,
            thread=target.thread,
            source_key=event.event_key,
            text=text,
            actor=actor,
            parts=parts,
            references=references,
            source_context=admission,
            mode=mode,
            session=session,
            raw=raw,
            **({'author_input': author_input} if author_input is not None else {}),
        )
