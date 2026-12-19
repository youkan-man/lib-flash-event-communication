import unittest
from typing import Literal

from flash_event_communication import Communicator, Message, on

Commands = Literal["add", "save", "read", "log"]


class Client(Communicator[Commands]):
    pass


class Receiver(Communicator):
    def __init__(self):
        super().__init__()
        self.saved = []

    @on("add", unpack=True)
    def add(self, a: int, b: int, *, scale: int = 1) -> int:
        return (a + b) * scale

    @on("save", unpack=True)
    def save(self, *values, **options):
        self.saved.append((values, options))

    @on("read")
    def read(self, message):
        return message


class ArgumentTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()
        self.addCleanup(self.client.close)
        self.receiver = Receiver()
        self.receiver.connect(self.client)
        self.receiver.aliases = ["desk"]

    def test_literal_subclass_and_direct_specialization(self):
        self.assertEqual(self.client.request("add", 1, 2, scale=3, target="desk"), 9)
        self.assertEqual(self.client.request("add", a=3, b=4), 7)
        peer = Communicator[Literal["add"]]()
        peer.connect(self.client)
        self.assertEqual(peer.request("add", 8, 2), 10)

    def test_message_keeps_payload_and_all_arguments(self):
        data = {"value": 42}
        msg = self.client.request("read", data, 2, 3, enabled=False, target="desk")
        self.assertIs(msg.payload, data)
        self.assertEqual(msg.args, (data, 2, 3))
        self.assertEqual(msg.kwargs, {"enabled": False})
        self.assertEqual(msg.target, "desk")
        with self.assertRaises(TypeError):
            msg.kwargs["enabled"] = True

    def test_no_arguments_explicit_none_and_named_payload(self):
        self.assertEqual(self.client.request("read").args, ())
        self.assertEqual(self.client.request("read", None).args, (None,))
        self.assertEqual(self.client.request("read", units="V").args, ())
        self.assertEqual(self.client.request("read", units="V").kwargs, {"units": "V"})
        legacy = self.client.request("read", payload=12)
        self.assertEqual(legacy, Message("read", self.client.name, 12))
        self.assertEqual(legacy.args, (12,))
        self.client.send("desk", "save", payload=None)
        self.client.send("desk", "save")
        self.assertEqual(self.receiver.saved, [((None,), {}), ((), {})])

    def test_direct_and_broadcast_support_both_handler_styles(self):
        inbox = []
        self.receiver.subscribe("save", inbox.append)
        self.assertEqual(self.client.send("desk", "save", 1, 2, tag="sensor"), 2)
        self.assertEqual(self.client.publish("save", 3, 4, tag="sample"), 2)
        self.assertEqual(
            self.receiver.saved,
            [
                ((1, 2), {"tag": "sensor"}),
                ((3, 4), {"tag": "sample"}),
            ],
        )
        self.assertEqual(inbox[0].args, (1, 2))
        self.assertEqual(inbox[1].kwargs, {"tag": "sample"})

    def test_runtime_unpacked_handler_is_invoked_only_once_on_type_error(self):
        calls = []

        def log(*, level):
            calls.append(level)
            raise TypeError("error in the handler")

        with (
            self.receiver.subscribe("log", log, unpack=True),
            self.assertRaisesRegex(TypeError, "error in the handler"),
        ):
            self.client.request("log", level=2)
        self.assertEqual(calls, [2])
        self.assertEqual(self.client.publish("log", level=3), 0)

    def test_stacked_decorators_preserve_per_topic_behavior(self):
        class Service(Communicator):
            @on("read")
            @on("add", unpack=True)
            def echo(self, item):
                return item

        with Client() as client:
            Service(host=client)
            self.assertEqual(client.request("read", 1).payload, 1)
            self.assertEqual(client.request("add", 2), 2)


class AsyncArgumentTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_send_publish_and_request(self):
        calls = []

        class Service(Communicator):
            @on("add", unpack=True)
            async def add(self, a, b, *, scale):
                return (a + b) * scale

        async def record(*values, **options):
            calls.append((values, options))

        with Client() as client:
            service = Service(host=client, aliases=["worker"])
            service.subscribe("save", record, unpack=True)
            result = await client.arequest("add", 2, 6, scale=2, target="worker")
            self.assertEqual(result, 16)
            self.assertEqual(await client.asend("worker", "save", 1, 2, force=True), 1)
            self.assertEqual(await client.apublish("save", 3, 4, force=False), 1)
            self.assertEqual(
                calls,
                [
                    ((1, 2), {"force": True}),
                    ((3, 4), {"force": False}),
                ],
            )
            with self.assertRaises(TypeError):
                client.publish("save", 1, 2)
            self.assertEqual(len(calls), 2)
