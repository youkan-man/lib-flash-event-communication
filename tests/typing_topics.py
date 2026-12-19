"""Static contract. Run with mypy --strict or Pyright, including unused-ignore checks."""
# pyright: reportUnnecessaryTypeIgnoreComment=true

from typing import Any, Literal, assert_type

from flash_event_communication import Communicator

Topics = Literal["lamp.set", "lamp.get"]


class Panel(Communicator[Topics]):
    pass


async def check_topics() -> None:
    panel = Panel()
    client = Communicator[Topics]()
    client.connect(panel)
    assert_type(panel.publish("lamp.set", True, level=3), int)
    assert_type(client.send("desk", "lamp.set", False), int)
    panel.request("lamp.get", target="desk")
    assert_type(await client.apublish("lamp.set", True), int)
    assert_type(await panel.asend("desk", "lamp.set", True), int)
    await client.arequest("lamp.get")
    assert_type(client.request_all("lamp.get", target="room"), list[Any])
    assert_type(await panel.arequest_all("lamp.get"), list[Any])

    # An unused ignore here means an invalid message name was silently accepted.
    panel.publish("typo")  # type: ignore[arg-type]
    client.send("desk", "typo")  # type: ignore[arg-type]
    panel.request("typo")  # type: ignore[arg-type]
    await client.apublish("typo")  # type: ignore[arg-type]
    await panel.asend("desk", "typo")  # type: ignore[arg-type]
    await client.arequest("typo")  # type: ignore[arg-type]
    client.request_all("typo")  # type: ignore[arg-type]
    await panel.arequest_all("typo")  # type: ignore[arg-type]
    panel.request_all("lamp.get", target=["a", "b"])  # type: ignore[arg-type]


async def check_binary_topics() -> None:
    controller = Communicator[Literal[b"\x01", b"\xff", "status"]]()
    receiver = Communicator[bytes](name=b"\x00", aliases=b"\x10\x20")
    receiver.aliases = ["dev", b"\x10"]
    receiver.connect(controller)
    assert_type(controller.send(b"\x10", b"\x01", 1), int)
    assert_type(controller.publish("status"), int)
    controller.request(b"\xff", target="dev")
    assert_type(await controller.asend(b"\x00", b"\xff"), int)
    assert_type(await controller.apublish(b"\x01"), int)
    await controller.arequest("status", target=b"\x10")
    controller.send("dev", b"status")  # type: ignore[arg-type]
    controller.publish("\x01")  # type: ignore[arg-type]
    receiver.publish("text")  # type: ignore[arg-type]
