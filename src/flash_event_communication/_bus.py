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
        self._addresses: dict[Name, _Member] = {}
        self._routes: dict[Name, dict[int, _Member]] = {}

    def _check_addresses(
        self, member: _Member, name: Name, aliases: tuple[Name, ...]
    ) -> None:
        if name in aliases:
            raise ValueError(f"alias matches primary name: {name!r}")
        for address in (name, *aliases):
            owner = self._addresses.get(address)
            if owner is not None and owner is not member:
                raise ValueError(f"duplicate name or alias: {address!r}")

    def set_addresses(
        self, member: _Member, name: Name, aliases: tuple[Name, ...]
    ) -> None:
        self._check_addresses(member, name, aliases)
        for old in (member.name, *member.aliases):
            del self._addresses[old]
        member._name = name
        member._aliases = aliases
        self._addresses.update(dict.fromkeys((name, *aliases), member))

    def attach(self, member: _Member) -> None:
        """Validate before leaving the previous group. Both groups must be locked."""
        self._check_addresses(member, member.name, member.aliases)
        if member._bus is not None:
            member._bus._detach(member)
        self._members[id(member)] = member
        self._addresses.update(dict.fromkeys((member.name, *member.aliases), member))
        for topic in member._flash_handlers:
            self._routes.setdefault(topic, {})[id(member)] = member
        member._bus = self

    def _unroute(self, member: _Member, topic: Name) -> None:
        recipients = self._routes[topic]
        del recipients[id(member)]
        if not recipients:
            del self._routes[topic]

    def _detach(self, member: _Member) -> None:
        del self._members[id(member)]
        for address in (member.name, *member.aliases):
            del self._addresses[address]
        for topic in member._flash_handlers:
            self._unroute(member, topic)

    @staticmethod
    def move(member: _Member, host: _Member | None) -> None:
        """Move one member atomically, leaving both groups untouched on conflict."""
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
            self._unroute(member, topic)

    def snapshot(
        self, sender: _Member, topic: Name, target: Name | None
    ) -> list[tuple[Name, Handler]]:
        if target is not None:
            member = self._addresses.get(target)
            if member is None:
                return []
            handlers = member._flash_handlers.get(topic, {})
            return [(member.name, fn) for fn in handlers.values()]
        return [
            (member.name, fn)
            for member in self._routes.get(topic, {}).values()
            if member is not sender
            for fn in member._flash_handlers[topic].values()
        ]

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
