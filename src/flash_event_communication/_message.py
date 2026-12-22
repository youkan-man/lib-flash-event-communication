from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from inspect import iscoroutinefunction, isfunction, ismethod
from types import FunctionType, MappingProxyType, MethodType
from typing import Any, Generic, TypeAlias, TypeVar, cast

Name: TypeAlias = str | bytes
T_co = TypeVar("T_co", covariant=True)
F = TypeVar("F", bound=Callable[..., Any])


@dataclass(frozen=True, slots=True)
class Message(Generic[T_co]):
    """An immutable envelope. The payload is passed by reference."""

    topic: Name
    sender: Name
    payload: T_co
    target: Name | None = None
    args: tuple[Any, ...] = ()
    kwargs: Mapping[str, Any] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        # Keep construction with Message(topic, sender, payload, target) equivalent.
        if not self.args and self.payload is not None:
            object.__setattr__(self, "args", (self.payload,))
        object.__setattr__(self, "kwargs", MappingProxyType(dict(self.kwargs)))


Handler = Callable[[Message[Any]], Any]


class NoHandlerError(LookupError):
    """A directed message or request has no matching handler."""


class AmbiguousHandlerError(LookupError):
    """Kept for compatibility. Requests now select the first matching handler."""


class ClosedError(RuntimeError):
    """The participant or its host has been closed."""


def check_label(value: object, kind: str) -> None:
    if isinstance(value, bytes):
        # Binary identifiers can consist entirely of whitespace or control bytes.
        if not value:
            raise ValueError(f"{kind} cannot be empty")
    elif isinstance(value, str):
        if not value.strip():
            raise ValueError(f"{kind} cannot be blank")
    else:
        raise TypeError(f"{kind} must be str or bytes")


def on(topic: Name, *, unpack: bool = False) -> Callable[[F], F]:
    """Receive a Message or unpacked arguments. Undecorated overrides inherit this binding."""
    check_label(topic, "topic")

    def decorate(method: F) -> F:
        if not isfunction(method):
            raise TypeError("@on requires an instance method")
        topics = getattr(method, "__flash_topics__", {})
        method.__dict__["__flash_topics__"] = {**topics, topic: unpack}
        return cast(F, method)

    return decorate


def is_async_handler(handler: Callable[..., Any]) -> bool:
    return iscoroutinefunction(handler) or iscoroutinefunction(type(handler).__call__)


def bind_handler(handler: Callable[..., Any], unpack: bool) -> Handler:
    """Adapt a callback according to its explicit argument mode."""
    if not unpack:
        return handler

    if is_async_handler(handler):

        async def invoke_async(message: Message[Any]) -> Any:
            return await handler(*message.args, **message.kwargs)

        return invoke_async

    def invoke(message: Message[Any]) -> Any:
        return handler(*message.args, **message.kwargs)

    return invoke


Listener = Callable[[object], Handler]


def listener_for(owner: object, handler: Callable[..., Any], unpack: bool) -> Listener:
    """Bind methods to their owner only for the duration of a delivery snapshot."""
    if ismethod(handler) and handler.__self__ is owner:
        function = handler.__func__
        return lambda member: bind_handler(MethodType(function, member), unpack)
    callback = bind_handler(handler, unpack)
    return lambda _: callback


def listeners(instance: object) -> Iterator[tuple[Name, Listener]]:
    # Resolve the implementation and the nearest explicit @on declarations
    # separately. Read class dictionaries so properties are never evaluated.
    bindings: dict[str, tuple[FunctionType, dict[Name, bool]]] = {}
    for base in reversed(type(instance).__mro__):
        for name, method in vars(base).items():
            if not isfunction(method):
                bindings.pop(name, None)
                continue
            topics = getattr(method, "__flash_topics__", None)
            if topics is None and name in bindings:
                topics = bindings[name][1]
            if topics:
                bindings[name] = method, topics

    for method, topics in bindings.values():
        bound = method.__get__(instance, type(instance))
        for topic, unpack in topics.items():
            yield topic, listener_for(instance, bound, unpack)
