from __future__ import annotations

import inspect
from collections.abc import Iterable
from typing import Any, Self
from uuid import uuid4

from ._bus import Subscription, _Bus, locked_bus
from ._message import (
    AmbiguousHandlerError,
    ClosedError,
    Handler,
    Message,
    NoHandlerError,
    check_label,
    listeners,
)

_Recipients = list[tuple[str, Handler]]
_Delivery = tuple[Message[Any], _Recipients]


def _alias_names(aliases: Iterable[str]) -> tuple[str, ...]:
    if isinstance(aliases, str):
        aliases = (aliases,)
    names: dict[str, None] = {}
    for alias in aliases:
        check_label(alias, "alias")
        names[alias] = None
    return tuple(names)


def _call(handler: Handler, message: Message[Any]) -> Any:
    result = handler(message)
    if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
            result.close()
        raise TypeError("handler returned an awaitable, use the async API")
    return result


async def _acall(handler: Handler, message: Message[Any]) -> Any:
    result = handler(message)
    if inspect.isawaitable(result):
        return await result
    return result


def _notify(message: Message[Any], handlers: _Recipients) -> int:
    for name, handler in handlers:
        if inspect.iscoroutinefunction(handler) or inspect.iscoroutinefunction(
            getattr(handler, "__call__", None)
        ):
            raise TypeError(f"async handler on {name!r}, use apublish() or asend()")

    errors = []
    for name, handler in handlers:
        try:
            _call(handler, message)
        except Exception as exc:
            exc.add_note(f"topic={message.topic!r}, recipient={name!r}")
            errors.append(exc)
    if errors:
        raise ExceptionGroup(f"delivery failed for {message.topic!r}", errors)
    return len(handlers)


async def _anotify(message: Message[Any], handlers: _Recipients) -> int:
    errors = []
    for name, handler in handlers:
        try:
            await _acall(handler, message)
        except Exception as exc:
            exc.add_note(f"topic={message.topic!r}, recipient={name!r}")
            errors.append(exc)
    if errors:
        raise ExceptionGroup(f"delivery failed for {message.topic!r}", errors)
    return len(handlers)


class Communicator:
    """Start independently, or join a group at construction or via connect()."""

    def __init__(
        self,
        *,
        host: Communicator | None = None,
        name: str | None = None,
        aliases: Iterable[str] = (),
    ) -> None:
        if host is not None and not isinstance(host, Communicator):
            raise TypeError("host must be a Communicator")
        if name is None:
            name = uuid4().hex
        check_label(name, "name")
        self._name = name
        self._aliases = _alias_names(aliases)
        self._flash_handlers: dict[str, dict[object, Handler]] = {}
        for topic, handler in listeners(self):
            self._flash_handlers.setdefault(topic, {})[object()] = handler
        self._bus: _Bus | None = None
        if host is None:
            _Bus(self).attach(self)
        else:
            with locked_bus(host) as bus:
                bus.attach(self)

    @property
    def host(self) -> Communicator | None:
        """The group's host, or None when this instance hosts its own group."""
        with locked_bus(self) as bus:
            return None if bus.host is self else bus.host

    @host.setter
    def host(self, host: Communicator | None) -> None:
        if host is None:
            self.disconnect()
        else:
            self.connect(host)

    def connect(self, host: Communicator) -> None:
        """Join the given participant's group, keeping addresses and subscriptions."""
        if not isinstance(host, Communicator):
            raise TypeError("host must be a Communicator")
        _Bus.move(self, host)

    def disconnect(self) -> None:
        """Return to a standalone group, ready to connect again."""
        _Bus.move(self, None)

    @property
    def name(self) -> str:
        """Primary address, also used as the sender of outgoing messages."""
        return self._name

    @name.setter
    def name(self, name: str) -> None:
        check_label(name, "name")
        with locked_bus(self) as bus:
            bus.set_addresses(self, name, self.aliases)

    @property
    def aliases(self) -> tuple[str, ...]:
        """Additional addresses in registration order."""
        return self._aliases

    @aliases.setter
    def aliases(self, aliases: Iterable[str]) -> None:
        names = _alias_names(aliases)
        with locked_bus(self) as bus:
            bus.set_addresses(self, self.name, names)

    def add_alias(self, alias: str) -> None:
        """Register another address without duplicating any subscription."""
        check_label(alias, "alias")
        with locked_bus(self) as bus:
            if alias not in self.aliases:
                bus.set_addresses(self, self.name, (*self.aliases, alias))

    def remove_alias(self, alias: str) -> None:
        """Release this participant's alias, if present."""
        check_label(alias, "alias")
        with locked_bus(self) as bus:
            if alias in self.aliases:
                remaining = tuple(item for item in self.aliases if item != alias)
                bus.set_addresses(self, self.name, remaining)

    @property
    def closed(self) -> bool:
        return self._bus is None

    def _connected_bus(self) -> _Bus:
        bus = self._bus
        if bus is None:
            raise ClosedError(f"{self.name!r} is closed")
        return bus

    def subscribe(self, topic: str, handler: Handler) -> Subscription:
        """Add a runtime handler, independently removable via the returned handle."""
        check_label(topic, "topic")
        if not callable(handler):
            raise TypeError("handler must be callable")
        with locked_bus(self) as bus:
            return bus.subscribe(self, topic, handler)

    def _delivery(self, topic: str, payload: Any, target: str | None) -> _Delivery:
        check_label(topic, "topic")
        with locked_bus(self) as bus:
            handlers = bus.snapshot(self, topic, target)
            message = Message(topic, self.name, payload, target)
        if target is not None and not handlers:
            raise NoHandlerError(f"no handler for {topic!r} on {target!r}")
        return message, handlers

    def _request(
        self, topic: str, payload: Any, target: str | None
    ) -> tuple[Handler, Message[Any]]:
        if target is not None:
            check_label(target, "target")
        message, handlers = self._delivery(topic, payload, target)
        if not handlers:
            raise NoHandlerError(f"no handler for {topic!r}")
        if len(handlers) != 1:
            raise AmbiguousHandlerError(f"{len(handlers)} handlers for {topic!r}")
        return handlers[0][1], message

    def publish(self, topic: str, payload: Any = None) -> int:
        """Notify other subscribers and return the number of handlers called."""
        return _notify(*self._delivery(topic, payload, None))

    async def apublish(self, topic: str, payload: Any = None) -> int:
        """Like publish, also awaiting async handlers in delivery order."""
        return await _anotify(*self._delivery(topic, payload, None))

    def send(self, target: str, topic: str, payload: Any = None) -> int:
        """Notify matching handlers by primary name or alias."""
        check_label(target, "target")
        return _notify(*self._delivery(topic, payload, target))

    async def asend(self, target: str, topic: str, payload: Any = None) -> int:
        """Like send, also awaiting async handlers."""
        check_label(target, "target")
        return await _anotify(*self._delivery(topic, payload, target))

    def request(self, topic: str, payload: Any = None, *, target: str | None = None) -> Any:
        """Call one handler, optionally selecting its owner by name or alias."""
        return _call(*self._request(topic, payload, target))

    async def arequest(
        self, topic: str, payload: Any = None, *, target: str | None = None
    ) -> Any:
        """Like request, also awaiting an async response."""
        return await _acall(*self._request(topic, payload, target))

    def close(self) -> None:
        """Disconnect this participant. Closing the host closes the entire group."""
        try:
            with locked_bus(self) as bus:
                bus.close(self)
        except ClosedError:
            pass

    def __enter__(self) -> Self:
        self._connected_bus()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
