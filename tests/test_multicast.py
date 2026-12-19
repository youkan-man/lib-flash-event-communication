import unittest

from flash_event_communication import Communicator, NoHandlerError, on


class Meter(Communicator):
    def __init__(self, label, calls):
        super().__init__()
        self.label = label
        self.calls = calls

    @on("read")
    def read(self, message):
        self.calls.append((self.label, message.target))
        return self.label


class MulticastTests(unittest.TestCase):
    def setUp(self):
        self.host = Communicator()
        self.addCleanup(self.host.close)
        self.calls = []
        self.first = Meter("a", self.calls)
        self.second = Meter("b", self.calls)
        self.other = Meter("c", self.calls)
        for meter in (self.first, self.second, self.other):
            meter.name = meter.label
            meter.connect(self.host)
        self.first.aliases = ["room", "room"]
        self.second.aliases = ["room"]

    def test_single_target_fans_out_and_request_only_invokes_first(self):
        self.assertEqual(self.host.send("room", "read"), 2)
        self.assertEqual(self.calls, [("a", "room"), ("b", "room")])
        self.calls.clear()
        self.assertEqual(self.host.request("read", target="room"), "a")
        self.assertEqual(self.calls, [("a", "room")])
        self.calls.clear()
        self.assertEqual(self.host.request_all("read", target="room"), ["a", "b"])
        self.assertEqual(self.calls, [("a", "room"), ("b", "room")])
        self.assertEqual(self.host.request_all("read", target="b"), ["b"])

    def test_one_address_is_not_a_sequence_of_targets(self):
        with self.assertRaises(TypeError):
            self.host.send(["a", "b"], "read")
        with self.assertRaises(TypeError):
            self.host.request_all("read", target=("a", "b"))
        self.assertEqual(self.calls, [])

    def test_untargeted_calls_skip_self_and_do_not_duplicate_aliases(self):
        self.assertEqual(self.first.request("read"), "b")
        self.assertEqual(self.calls, [("b", None)])
        self.assertEqual(self.first.request_all("read"), ["b", "c"])
        self.assertEqual(self.host.request_all("read"), ["a", "b", "c"])

    def test_order_is_stable_until_address_is_released(self):
        self.first.name = "renamed"
        self.first.add_alias("spare")
        self.first.remove_alias("spare")
        self.assertEqual(self.host.request("read", target="room"), "a")
        self.first.remove_alias("room")
        self.first.add_alias("room")
        self.assertEqual(self.host.request_all("read", target="room"), ["b", "a"])
        self.second.close()
        self.assertEqual(self.host.request_all("read", target="room"), ["a"])
        self.first.disconnect()
        self.assertEqual(self.host.request_all("read", target="room"), [])
        self.first.close()

    def test_same_primary_name_skips_non_subscribers(self):
        Communicator(host=self.host, name=b"\x80")
        self.first.name = self.second.name = b"\x80"
        self.assertEqual(self.host.request("read", target=b"\x80"), "a")
        self.assertEqual(self.host.send(b"\x80", "read"), 2)
        self.assertEqual(self.host.request_all("read", target=b"\x80"), ["a", "b"])
        self.first.name = "individual"
        self.assertEqual(self.host.request_all("read", target=b"\x80"), ["b"])

    def test_empty_none_and_list_results(self):
        self.assertEqual(self.host.request_all("missing"), [])
        self.assertEqual(self.host.request_all("read", target="missing"), [])
        with self.assertRaises(NoHandlerError):
            self.host.request("missing", target="room")
        self.first.subscribe("get", lambda message: None)
        self.second.subscribe("get", lambda message: [1, 2])
        self.assertIsNone(self.host.request("get", target="room"))
        self.assertEqual(self.host.request_all("get", target="room"), [None, [1, 2]])

    def test_delivery_uses_snapshot_even_when_an_alias_changes(self):
        def first(message):
            self.second.remove_alias("room")
            self.other.add_alias("room")
            return "a"

        self.first.subscribe("change", first)
        self.second.subscribe("change", lambda message: "b")
        self.other.subscribe("change", lambda message: "c")
        self.assertEqual(self.host.request_all("change", target="room"), ["a", "b"])
        self.assertEqual(self.host.request_all("change", target="room"), ["a", "c"])

    def test_first_error_is_not_a_fallback_and_all_attempts_every_handler(self):
        def fail(message):
            raise ValueError("bad response")

        self.first.subscribe("check", fail)
        self.second.subscribe("check", self.calls.append)
        with self.assertRaisesRegex(ValueError, "bad response"):
            self.host.request("check", target="room")
        self.assertEqual(self.calls, [])
        with self.assertRaises(ExceptionGroup) as caught:
            self.host.request_all("check", target="room")
        self.assertEqual(len(caught.exception.exceptions), 1)
        self.assertEqual(len(self.calls), 1)


class AsyncMulticastTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_single_target_all_and_first(self):
        calls = []

        def first(value, *, step):
            calls.append("a")
            return value + step

        async def second(value, *, step):
            calls.append("b")
            return value - step

        with Communicator() as host:
            a = Communicator(host=host, aliases=b"\x01")
            b = Communicator(host=host, aliases=b"\x01")
            a.subscribe(b"read", first, unpack=True)
            b.subscribe(b"read", second, unpack=True)
            self.assertEqual(
                await host.arequest(b"read", 10, step=3, target=b"\x01"), 13
            )
            self.assertEqual(calls, ["a"])
            calls.clear()
            self.assertEqual(
                await host.arequest_all(b"read", 10, step=3, target=b"\x01"),
                [13, 7],
            )
            self.assertEqual(calls, ["a", "b"])
            calls.clear()
            self.assertEqual(await host.asend(b"\x01", b"read", 10, step=3), 2)
            self.assertEqual(calls, ["a", "b"])
            self.assertEqual(await host.arequest_all("missing", target=b"\x01"), [])
            calls.clear()
            with self.assertRaisesRegex(TypeError, "arequest_all"):
                host.request_all(b"read", 10, step=3, target=b"\x01")
            self.assertEqual(calls, [])
