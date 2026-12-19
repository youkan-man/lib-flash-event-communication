"""Static contract. Run with mypy --strict or Pyright, including unused-ignore checks."""
# pyright: reportUnnecessaryTypeIgnoreComment=true

from typing import Literal, assert_type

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

    # An unused ignore here means an invalid message name was silently accepted.
    panel.publish("typo")  # type: ignore[arg-type]
    client.send("desk", "typo")  # type: ignore[arg-type]
    panel.request("typo")  # type: ignore[arg-type]
    await client.apublish("typo")  # type: ignore[arg-type]
    await panel.asend("desk", "typo")  # type: ignore[arg-type]
    await client.arequest("typo")  # type: ignore[arg-type]
