from __future__ import annotations

import inspect
from collections.abc import Callable, Iterable
from typing import Any, Generic, Literal, Self, TypeVar, overload
from uuid import uuid4

from ._bus import Subscription, _Bus, default_bus, locked_bus
from ._message import (
    ClosedError,
    Handler,
    Listener,
    Message,
    Name,
    NoHandlerError,
    check_label,
    is_async_handler,
    listener_for,
    listeners,
)

_Recipients = list[tuple[Name, Handler]]
_Delivery = tuple[Message[Any], _Recipients]
_Topic = TypeVar("_Topic", bound=Name)
_MISSING = object()


def _alias_names(aliases: Name | Iterable[Name]) -> tuple[Name, ...]:
    if isinstance(aliases, (str, bytes)):
        aliases = (aliases,)
    names: dict[Name, None] = {}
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


def _notify(
    message: Message[Any], handlers: _Recipients, *, results: list[Any] | None = None
) -> int:
    for name, handler in handlers:
        if is_async_handler(handler):
            api = "arequest_all()" if results is not None else "apublish() or asend()"
            raise TypeError(f"async handler on {name!r}, use {api}")

    errors = []
    for name, handler in handlers:
        try:
            value = _call(handler, message)
            if results is not None:
                results.append(value)
        except Exception as exc:  # noqa: BLE001 - report every failure in the group
            exc.add_note(f"topic={message.topic!r}, recipient={name!r}")
            errors.append(exc)
    if errors:
        raise ExceptionGroup(f"delivery failed for {message.topic!r}", errors)
    return len(handlers)


async def _anotify(
    message: Message[Any], handlers: _Recipients, *, results: list[Any] | None = None
) -> int:
    errors = []
    for name, handler in handlers:
        try:
            value = await _acall(handler, message)
            if results is not None:
                results.append(value)
        except Exception as exc:  # noqa: BLE001 - report every failure in the group
            exc.add_note(f"topic={message.topic!r}, recipient={name!r}")
            errors.append(exc)
    if errors:
        raise ExceptionGroup(f"delivery failed for {message.topic!r}", errors)
    return len(handlers)


class Communicator(Generic[_Topic]):
    """Participate in the shared default group unless an explicit host is given."""

    def __init__(
        self,
        *,
        host: Communicator[Any] | None = None,
        name: Name | None = None,
        aliases: Name | Iterable[Name] = (),
    ) -> None:
        if host is not None and not isinstance(host, Communicator):
            raise TypeError("host must be a Communicator")
        if name is None:
            name = uuid4().hex
        check_label(name, "name")
        self._name = name
        self._aliases = _alias_names(aliases)
        self._flash_handlers: dict[Name, dict[object, Listener]] = {}
        for topic, handler in listeners(self):
            self._flash_handlers.setdefault(topic, {})[object()] = handler
        self._bus: _Bus | None = None
        if host is None:
            with default_bus.lock:
                default_bus.attach(self)
        else:
            with locked_bus(host) as bus:
                bus.attach(self, via=host)

    @property
    def host(self) -> Communicator[Any] | None:
        """The explicit host, or None for default peers and group owners."""
        with locked_bus(self) as bus:
            return None if bus.host is self else bus.host

    @host.setter
    def host(self, host: Communicator[Any] | None) -> None:
        if host is None:
            self.disconnect()
        else:
            self.connect(host)

    def connect(self, host: Communicator[Any] | None = None) -> None:
        """Join a private group, or return to the shared default when called alone."""
        if host is not None and not isinstance(host, Communicator):
            raise TypeError("host must be a Communicator")
        _Bus.move(self, host)

    def disconnect(self) -> None:
        """Return to a standalone group, ready to connect again."""
        _Bus.move(self, None, isolate=True)

    @property
    def name(self) -> Name:
        """Primary address, also used as the sender of outgoing messages."""
        return self._name

    @name.setter
    def name(self, name: Name) -> None:
        check_label(name, "name")
        with locked_bus(self) as bus:
            bus.set_addresses(self, name, self.aliases)

    @property
    def aliases(self) -> tuple[Name, ...]:
        """Additional addresses in registration order."""
        return self._aliases

    @aliases.setter
    def aliases(self, aliases: Name | Iterable[Name]) -> None:
        names = _alias_names(aliases)
        with locked_bus(self) as bus:
            bus.set_addresses(self, self.name, names)

    def add_alias(self, alias: Name) -> None:
        """Register another address without duplicating any subscription."""
        check_label(alias, "alias")
        with locked_bus(self) as bus:
            if alias not in self.aliases:
                bus.set_addresses(self, self.name, (*self.aliases, alias))

    def remove_alias(self, alias: Name) -> None:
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

    @overload
    def subscribe(
        self, topic: Name, handler: Handler, *, unpack: Literal[False] = False
    ) -> Subscription: ...

    @overload
    def subscribe(
        self, topic: Name, handler: Callable[..., Any], *, unpack: bool
    ) -> Subscription: ...

    def subscribe(
        self, topic: Name, handler: Callable[..., Any], *, unpack: bool = False
    ) -> Subscription:
        """Subscribe to the envelope or receive the original arguments with unpack=True."""
        check_label(topic, "topic")
        if not callable(handler):
            raise TypeError("handler must be callable")
        bound = listener_for(self, handler, unpack)
        with locked_bus(self) as bus:
            return bus.subscribe(self, topic, bound)

    def _delivery(
        self,
        topic: Name,
        target: Name | None,
        payload: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        *,
        first_only: bool = False,
        require_target: bool = False,
    ) -> _Delivery:
        check_label(topic, "topic")
        if require_target or target is not None:
            check_label(target, "target")
        if payload is _MISSING:
            payload = None
        else:
            args = (payload, *args)
        with locked_bus(self) as bus:
            handlers = bus.snapshot(self, topic, target, first_only=first_only)
            message = Message(topic, self.name, payload, target, args, kwargs)
        if not handlers and (first_only or require_target):
            where = "" if target is None else f" on {target!r}"
            raise NoHandlerError(f"no handler for {topic!r}{where}")
        return message, handlers

    def _request(
        self,
        topic: Name,
        target: Name | None,
        payload: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> tuple[Handler, Message[Any]]:
        message, handlers = self._delivery(
            topic, target, payload, args, kwargs, first_only=True
        )
        return handlers[0][1], message

    def publish(
        self, topic: _Topic, payload: Any = _MISSING, *args: Any, **kwargs: Any
    ) -> int:
        """Notify other subscribers and return the number of handlers called."""
        return _notify(*self._delivery(topic, None, payload, args, kwargs))

    async def apublish(
        self, topic: _Topic, payload: Any = _MISSING, *args: Any, **kwargs: Any
    ) -> int:
        """Like publish, also awaiting async handlers in delivery order."""
        return await _anotify(*self._delivery(topic, None, payload, args, kwargs))

    def send(
        self,
        target: Name,
        topic: _Topic,
        payload: Any = _MISSING,
        *args: Any,
        **kwargs: Any,
    ) -> int:
        """Notify every matching handler at one shared name or alias."""
        delivery = self._delivery(
            topic, target, payload, args, kwargs, require_target=True
        )
        return _notify(*delivery)

    async def asend(
        self,
        target: Name,
        topic: _Topic,
        payload: Any = _MISSING,
        *args: Any,
        **kwargs: Any,
    ) -> int:
        """Like send, also awaiting async handlers."""
        delivery = self._delivery(
            topic, target, payload, args, kwargs, require_target=True
        )
        return await _anotify(*delivery)

    def request(
        self,
        topic: _Topic,
        payload: Any = _MISSING,
        *args: Any,
        target: Name | None = None,
        **kwargs: Any,
    ) -> Any:
        """Call only the first matching handler and return its result."""
        return _call(*self._request(topic, target, payload, args, kwargs))

    async def arequest(
        self,
        topic: _Topic,
        payload: Any = _MISSING,
        *args: Any,
        target: Name | None = None,
        **kwargs: Any,
    ) -> Any:
        """Like request, also awaiting an async response."""
        return await _acall(*self._request(topic, target, payload, args, kwargs))

    def request_all(
        self,
        topic: _Topic,
        payload: Any = _MISSING,
        *args: Any,
        target: Name | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Return all matching results in delivery order, or [] if none match."""
        results: list[Any] = []
        _notify(*self._delivery(topic, target, payload, args, kwargs), results=results)
        return results

    async def arequest_all(
        self,
        topic: _Topic,
        payload: Any = _MISSING,
        *args: Any,
        target: Name | None = None,
        **kwargs: Any,
    ) -> list[Any]:
        """Like request_all, also awaiting async handlers in delivery order."""
        results: list[Any] = []
        await _anotify(
            *self._delivery(topic, target, payload, args, kwargs), results=results
        )
        return results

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
