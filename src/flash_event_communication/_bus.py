from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from threading import RLock
from typing import TYPE_CHECKING, Any, Self
from weakref import ref

from ._message import ClosedError, Handler, Name

if TYPE_CHECKING:
    from ._communicator import Communicator

    _Member = Communicator[Any]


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

    def __init__(self, host: _Member) -> None:
        self.lock = RLock()
        self.host = host
        # Identity keys also work for unhashable participants and survive renames.
        self._members: dict[int, _Member] = {}
        self._addresses: dict[Name, dict[int, _Member]] = {}
        self._routes: dict[Name, dict[int, _Member]] = {}

    @staticmethod
    def _unregister(
        index: dict[Name, dict[int, _Member]], key: Name, member: _Member
    ) -> None:
        recipients = index[key]
        del recipients[id(member)]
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
            self._unregister(self._addresses, address, member)
        for address in current - previous:
            self._addresses.setdefault(address, {})[id(member)] = member
        member._name = name
        member._aliases = aliases

    def attach(self, member: _Member) -> None:
        """Attach once per address and topic. Both groups must be locked."""
        if member.name in member.aliases:
            raise ValueError(f"alias matches primary name: {member.name!r}")
        if member._bus is not None:
            member._bus._detach(member)
        self._members[id(member)] = member
        for address in (member.name, *member.aliases):
            self._addresses.setdefault(address, {})[id(member)] = member
        for topic in member._flash_handlers:
            self._routes.setdefault(topic, {})[id(member)] = member
        member._bus = self

    def _detach(self, member: _Member) -> None:
        del self._members[id(member)]
        for address in (member.name, *member.aliases):
            self._unregister(self._addresses, address, member)
        for topic in member._flash_handlers:
            self._unregister(self._routes, topic, member)

    @staticmethod
    def move(member: _Member, host: _Member | None) -> None:
        """Move one member atomically between groups."""
        while True:
            source = member._connected_bus()
            target = _Bus(member) if host is None else host._connected_bus()
            # Opposite moves between two groups must take the locks in the same order.
            first, second = sorted((source, target), key=id)
            with first.lock, second.lock:
                if member._bus is not source or (
                    host is not None and host._bus is not target
                ):
                    continue
                if source is target or (host is None and source.host is member):
                    return
                if source.host is member and len(source._members) > 1:
                    raise ValueError("cannot move a host with other participants")
                target.attach(member)
                return

    def subscribe(self, member: _Member, topic: Name, handler: Handler) -> Subscription:
        token = object()
        member._flash_handlers.setdefault(topic, {})[token] = handler
        self._routes.setdefault(topic, {})[id(member)] = member
        return Subscription(member, topic, token)

    def unsubscribe(self, member: _Member, topic: Name, token: object) -> None:
        handlers = member._flash_handlers.get(topic)
        if handlers is None:
            return
        handlers.pop(token, None)
        if not handlers:
            del member._flash_handlers[topic]
            self._unregister(self._routes, topic, member)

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
        for member in members.values():
            if target is None and member is sender:
                continue
            for handler in member._flash_handlers.get(topic, {}).values():
                handlers.append((member.name, handler))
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
