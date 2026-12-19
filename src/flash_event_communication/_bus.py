from __future__ import annotations

from threading import RLock
from typing import TYPE_CHECKING
from weakref import ref

from ._message import ClosedError, Handler, listeners

if TYPE_CHECKING:
    from ._communicator import Communicator


class Subscription:
    """An individual subscription. Unsubscribe explicitly or use a with block."""

    def __init__(self, bus: _Bus, name: str, topic: str, token: object) -> None:
        self._bus = ref(bus)
        self._name = name
        self._topic = topic
        self._token = token

    def unsubscribe(self) -> None:
        bus = self._bus()
        if bus is not None:
            bus.unsubscribe(self._name, self._topic, self._token)

    def __enter__(self) -> Subscription:
        return self

    def __exit__(self, *exc: object) -> None:
        self.unsubscribe()


class _Bus:
    """One host's membership and routing tables. Never run handlers under the lock."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._members: dict[str, Communicator] = {}
        self._routes: dict[str, dict[str, dict[object, Handler]]] = {}

    def _check(self, member: Communicator) -> None:
        if self._members.get(member.name) is not member:
            raise ClosedError(f"{member.name!r} is closed")

    def join(self, member: Communicator, host: Communicator | None) -> None:
        initial = list(listeners(member))
        with self._lock:
            if host is not None:
                self._check(host)
            if member.name in self._members:
                raise ValueError(f"duplicate name: {member.name!r}")
            self._members[member.name] = member
            for topic, handler in initial:
                self.subscribe(member, topic, handler)

    def subscribe(self, member: Communicator, topic: str, handler: Handler) -> Subscription:
        with self._lock:
            self._check(member)
            token = object()
            recipients = self._routes.setdefault(topic, {})
            recipients.setdefault(member.name, {})[token] = handler
            return Subscription(self, member.name, topic, token)

    def unsubscribe(self, name: str, topic: str, token: object) -> None:
        with self._lock:
            recipients = self._routes.get(topic)
            if not recipients or name not in recipients:
                return
            handlers = recipients[name]
            handlers.pop(token, None)
            if not handlers:
                del recipients[name]
            if not recipients:
                del self._routes[topic]

    def snapshot(
        self, sender: Communicator, topic: str, target: str | None
    ) -> list[tuple[str, Handler]]:
        with self._lock:
            self._check(sender)
            recipients = self._routes.get(topic, {})
            if target is not None:
                return [(target, fn) for fn in recipients.get(target, {}).values()]
            return [
                (name, fn)
                for name, handlers in recipients.items()
                if name != sender.name
                for fn in handlers.values()
            ]

    def close(self, member: Communicator) -> None:
        with self._lock:
            if self._members.get(member.name) is not member:
                return
            if member._is_host:
                for participant in self._members.values():
                    participant._bus = None
                self._members.clear()
                self._routes.clear()
            else:
                member._bus = None
                del self._members[member.name]
                for topic, recipients in list(self._routes.items()):
                    recipients.pop(member.name, None)
                    if not recipients:
                        del self._routes[topic]
