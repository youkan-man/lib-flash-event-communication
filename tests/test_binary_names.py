import unittest
from typing import Literal

from flash_event_communication import Communicator, Message, NoHandlerError, on


class Device(Communicator):
    @on(b"\x00\xff")
    def reply(self, message):
        self.send(message.sender, b"\x80", message)

    @on(b"read")
    @on("read")
    def read(self, message):
        return message.topic


class BinaryNameTests(unittest.TestCase):
    def test_raw_names_and_aliases_survive_reply(self):
        with Communicator[Literal[b"\x00\xff"]](name=b"\x00") as client:
            device = Device()
            device.name = b"\xff"
            device.aliases = ["meter", b"\x00\x01", b"\x00\x01"]
            device.connect(client)
            self.assertEqual(device.aliases, ("meter", b"\x00\x01"))
            replies = []
            client.subscribe(b"\x80", replies.append)
            client.send(b"\x00\x01", b"\x00\xff", 1, 2, unit="V")
            self.assertEqual(len(replies), 1)
            reply = replies[0]
            self.assertEqual(
                (reply.sender, reply.target, reply.topic), (b"\xff", b"\x00", b"\x80")
            )
            original = reply.payload
            self.assertEqual(
                original,
                Message(b"\x00\xff", b"\x00", 1, b"\x00\x01", (1, 2), {"unit": "V"}),
            )

    def test_same_spelling_different_name_and_topic(self):
        with Communicator() as client:
            text = Communicator(host=client, name="desk")
            binary = Communicator(host=client, name=b"desk")
            text.subscribe("read", lambda msg: 1)
            binary.subscribe(b"read", lambda msg: 2)
            self.assertEqual(client.request("read", target="desk"), 1)
            self.assertEqual(client.request(b"read", target=b"desk"), 2)
            with self.assertRaises(NoHandlerError):
                client.send(b"desk", "read")
            with self.assertRaises(NoHandlerError):
                client.send("desk", b"read")
            self.assertEqual(client.publish(b"read"), 1)
            self.assertEqual(client.publish("read"), 1)

    def test_single_bytes_alias_is_one_address(self):
        with Communicator() as client:
            device = Device(host=client, aliases=b"meter")
            self.assertEqual(device.aliases, (b"meter",))
            self.assertEqual(client.request(b"read", target=b"meter"), b"read")
            self.assertEqual(client.request("read", target=b"meter"), "read")
            device.aliases = b"\xff\x00"
            device.add_alias(b"meter")
            device.remove_alias(b"\xff\x00")
            self.assertEqual(device.aliases, (b"meter",))
            with self.assertRaises(NoHandlerError):
                client.request(b"read", target=b"\xff\x00")

    def test_shared_binary_address_and_reassignment_across_hosts(self):
        with Communicator() as first, Communicator(name=b"reserved") as second:
            device = Device(host=first, name="meter", aliases=[b"reserved"])
            peer = Device(host=first, name=b"reserved")
            self.assertEqual(first.send(b"reserved", b"read"), 2)
            device.connect(second)
            self.assertEqual(first.request_all(b"read", target=b"reserved"), [b"read"])
            self.assertEqual(second.request(b"read", target=b"reserved"), b"read")
            peer.close()
            device.name = b"meter"
            device.aliases = ["meter"]
            device.connect(second)
            self.assertEqual(first.publish(b"read"), 0)
            self.assertEqual(second.request(b"read", target="meter"), b"read")
            self.assertEqual(second.request("read", target=b"meter"), "read")

    def test_nonempty_binary_values_are_not_stripped_or_decoded(self):
        with Communicator(name=b"\x20") as client:
            device = Communicator(host=client, name=b"\r\n")
            device.subscribe(b"\t", lambda msg: msg.sender)
            self.assertEqual(client.request(b"\t", target=b"\r\n"), b"\x20")
            for invalid, error in (
                (b"", ValueError),
                (" ", ValueError),
                (bytearray(b"x"), TypeError),
            ):
                with self.subTest(invalid=invalid):
                    with self.assertRaises(error):
                        device.name = invalid
                    with self.assertRaises(error):
                        device.add_alias(invalid)
                    with self.assertRaises(error):
                        on(invalid)
                    with self.assertRaises(error):
                        client.publish(invalid)
                    with self.assertRaises(error):
                        client.send(invalid, b"\t")
            self.assertEqual(device.name, b"\r\n")


class AsyncBinaryNameTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_binary_calls_and_unsubscribe(self):
        async def add(a, b, *, offset=0):
            return a + b + offset

        with Communicator[bytes]() as client:
            device = Communicator(host=client, name=b"\x00", aliases=b"\x01")
            with device.subscribe(b"\xff", add, unpack=True):
                self.assertEqual(await client.asend(b"\x00", b"\xff", 1, 2), 1)
                self.assertEqual(await client.apublish(b"\xff", 1, 2), 1)
                value = await client.arequest(b"\xff", 1, 2, offset=3, target=b"\x01")
                self.assertEqual(value, 6)
            self.assertEqual(await client.apublish(b"\xff", 1, 2), 0)
