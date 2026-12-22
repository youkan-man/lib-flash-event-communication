from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from threading import RLock
from typing import TYPE_CHECKING, Any, Self
from weakref import ref

from ._message import ClosedError, Handler, Listener, Name

if TYPE_CHECKING:
    from ._communicator import Communicator

    _Member = Communicator[Any]
    _Index = dict[Name, dict[int, ref[_Member]]]


@contextmanager
def locked_bus(member: _Member) -> Iterator[_Bus]:
    """Lock the current group, retrying if a move won the race."""
    while True:
        bus = member._connected_bus()
        with bus.lock:
            if member._bus is bus:
                yield bus
                return


class Subscription:
    """A subscription follows its owner through name and host changes."""

    def __init__(self, member: _Member, topic: Name, token: object) -> None:
        self._member = ref(member)
        self._topic = topic
        self._token = token

    def unsubscribe(self) -> None:
        member = self._member()
        if member is None:
            return
        try:
            with locked_bus(member) as bus:
                bus.unsubscribe(member, self._topic, self._token)
        except ClosedError:
            pass  # Closing the member already removed all its subscriptions.

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.unsubscribe()


class _Bus:
    """Group indexes. Callers hold the group lock, never while running handlers."""

    def __init__(self, host: _Member | None = None) -> None:
        self.lock = RLock()
        self.host = host
        # Explicit groups own their participants. The default bus never owns them.
        self._members: dict[int, _Member] = {}
        self._addresses: _Index = {}
        self._routes: _Index = {}

    def _register(self, index: _Index, key: Name, member: _Member) -> None:
        token = id(member)
        current = index.get(key, {}).get(token)
        if current is not None and current() is member:
            return

        def expired(dead: ref[_Member]) -> None:
            # Do not capture the participant. A reused id may have a newer entry.
            with self.lock:
                if index.get(key, {}).get(token) is dead:
                    self._unregister(index, key, token)

        # Allocating the weakref may collect the last old recipient for this key.
        reference = ref(member, expired) if self.host is None else ref(member)
        index.setdefault(key, {})[token] = reference

    @staticmethod
    def _unregister(index: _Index, key: Name, token: int) -> None:
        recipients = index[key]
        del recipients[token]
        if not recipients:
            del index[key]

    def set_addresses(
        self, member: _Member, name: Name, aliases: tuple[Name, ...]
    ) -> None:
        if name in aliases:
            raise ValueError(f"alias matches primary name: {name!r}")
        # Updating unrelated aliases must not change who answers first.
        previous = {member.name, *member.aliases}
        current = {name, *aliases}
        for address in previous - current:
            self._unregister(self._addresses, address, id(member))
        for address in current - previous:
            self._register(self._addresses, address, member)
        member._name = name
        member._aliases = aliases

    def attach(self, member: _Member, *, via: _Member | None = None) -> None:
        """An explicit connection to a default peer starts a private group."""
        if member.name in member.aliases:
            raise ValueError(f"alias matches primary name: {member.name!r}")
        if self.host is None and via is not None:
            private = _Bus(via)
            with private.lock:
                private.attach(via)
                private.attach(member)
            return
        if member._bus is not None:
            member._bus._detach(member)
        if self.host is not None:
            self._members[id(member)] = member
        for address in (member.name, *member.aliases):
            self._register(self._addresses, address, member)
        for topic in member._flash_handlers:
            self._register(self._routes, topic, member)
        member._bus = self

    def _detach(self, member: _Member) -> None:
        if self.host is not None:
            del self._members[id(member)]
        for address in (member.name, *member.aliases):
            self._unregister(self._addresses, address, id(member))
        for topic in member._flash_handlers:
            self._unregister(self._routes, topic, id(member))

    @staticmethod
    def move(member: _Member, host: _Member | None, *, isolate: bool = False) -> None:
        """Move one member atomically between groups."""
        while True:
            source = member._connected_bus()
            if host is member:
                return
            if host is not None:
                target = host._connected_bus()
            else:
                target = _Bus(member) if isolate else default_bus
            # Weakref cleanup can acquire the default lock inside a private lock.
            first, second = sorted(
                (source, target), key=lambda bus: (bus is default_bus, id(bus))
            )
            with first.lock, second.lock:
                if member._bus is not source or (
                    host is not None and host._bus is not target
                ):
                    continue
                if source is target and (host is None or source.host is not None):
                    return
                if isolate and source.host is member:
                    return
                if source.host is member and len(source._members) > 1:
                    raise ValueError("cannot move a host with other participants")
                target.attach(member, via=host)
                return

    def subscribe(
        self, member: _Member, topic: Name, handler: Listener
    ) -> Subscription:
        token = object()
        member._flash_handlers.setdefault(topic, {})[token] = handler
        self._register(self._routes, topic, member)
        return Subscription(member, topic, token)

    def unsubscribe(self, member: _Member, topic: Name, token: object) -> None:
        handlers = member._flash_handlers.get(topic)
        if handlers is None:
            return
        handlers.pop(token, None)
        if not handlers:
            del member._flash_handlers[topic]
            self._unregister(self._routes, topic, id(member))

    def snapshot(
        self, sender: _Member, topic: Name, target: Name | None, *, first_only: bool
    ) -> list[tuple[Name, Handler]]:
        # A directed lookup uses address registration order. An untargeted lookup
        # uses topic subscription order and excludes the sender.
        members = (
            self._routes.get(topic) if target is None else self._addresses.get(target)
        )
        if not members:
            return []
        handlers: list[tuple[Name, Handler]] = []
        # A weakref callback may remove an entry during iteration.
        for reference in tuple(members.values()):
            member = reference()
            if member is None or (target is None and member is sender):
                continue
            for listener in member._flash_handlers.get(topic, {}).values():
                handlers.append((member.name, listener(member)))
                if first_only:
                    return handlers
        return handlers

    def close(self, member: _Member) -> None:
        if member is self.host:
            for participant in self._members.values():
                participant._bus = None
                participant._flash_handlers.clear()
            self._members.clear()
            self._addresses.clear()
            self._routes.clear()
        else:
            self._detach(member)
            member._bus = None
            member._flash_handlers.clear()


default_bus = _Bus()
