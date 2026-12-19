from __future__ import annotations

from dataclasses import dataclass
from inspect import isfunction
from typing import Any, Callable, Generic, Iterator, TypeVar

T = TypeVar("T", covariant=True)
F = TypeVar("F", bound=Callable[..., Any])


@dataclass(frozen=True, slots=True)
class Message(Generic[T]):
    """An immutable envelope. The payload is passed by reference."""

    topic: str
    sender: str
    payload: T
    target: str | None = None


Handler = Callable[[Message[Any]], Any]


class NoHandlerError(LookupError):
    """A directed message or request has no matching handler."""


class AmbiguousHandlerError(LookupError):
    """More than one handler would answer a request."""


class ClosedError(RuntimeError):
    """The participant or its host has been closed."""


def check_label(value: str, kind: str) -> None:
    if not isinstance(value, str):
        raise TypeError(f"{kind} must be a string")
    if not value.strip():
        raise ValueError(f"{kind} cannot be blank")


def on(topic: str) -> Callable[[F], F]:
    """Register an instance method when its Communicator is initialized."""
    check_label(topic, "topic")

    def decorate(method: F) -> F:
        if not isfunction(method):
            raise TypeError("@on requires an instance method")
        topics = getattr(method, "__flash_topics__", ())
        if topic not in topics:
            setattr(method, "__flash_topics__", (*topics, topic))
        return method

    return decorate


def listeners(instance: object) -> Iterator[tuple[str, Handler]]:
    # Resolve overrides in Python's MRO without evaluating unrelated properties.
    attributes: dict[str, Any] = {}
    for base in reversed(type(instance).__mro__):
        attributes.update(vars(base))
    for method in attributes.values():
        if isfunction(method):
            for topic in getattr(method, "__flash_topics__", ()):
                yield topic, method.__get__(instance, type(instance))
