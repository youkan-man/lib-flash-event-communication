import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from flash_event_communication import (
    ClosedError,
    Communicator,
    Message,
    NoHandlerError,
    on,
)


class Sensor(Communicator):
    def __init__(self):
        super().__init__()
        self.value = 23.5

    @on("read")
    def read(self, message):
        return self.value

    @on("poll")
    def poll(self, message):
        self.send(message.sender, "reading", self.value)


class ConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.host = Communicator()
        self.peer = Sensor()
        self.addCleanup(self.host.close)
        self.addCleanup(self.peer.close)

    def test_no_communication_settings_required(self):
        self.assertIsNone(self.peer.host)
        self.assertEqual(self.host.publish("read"), 1)
        self.assertEqual(self.host.request("read"), 23.5)
        self.peer.connect(self.host)
        self.assertIs(self.peer.host, self.host)
        self.assertEqual(self.host.request("read"), 23.5)
        self.assertEqual(self.host.request("read", target=self.peer.name), 23.5)

    def test_configure_before_and_after_connection(self):
        self.peer.aliases = ["room", "室温計"]
        self.peer.name = "old"
        self.peer.host = self.host
        self.assertEqual(self.host.request("read", target="室温計"), 23.5)
        self.peer.name = "sensor"
        self.peer.aliases = ["room", "new", "room"]
        self.assertEqual(self.peer.aliases, ("room", "new"))
        for target in ("old", "室温計"):
            with self.assertRaises(NoHandlerError):
                self.host.request("read", target=target)
        for target in ("sensor", "room", "new"):
            self.assertEqual(self.host.request("read", target=target), 23.5)
        self.peer.aliases = []
        self.assertEqual(self.peer.aliases, ())
        self.assertEqual(self.host.request("read", target="sensor"), 23.5)

    def test_host_and_peer_can_be_renamed_during_use(self):
        messages = []
        token = self.host.subscribe("reading", messages.append)
        self.peer.connect(self.host)
        self.host.name = "controller"
        self.host.aliases = ["main"]
        self.peer.name = "sensor"
        self.host.send("sensor", "poll")
        self.assertEqual(messages, [Message("reading", "sensor", 23.5, "controller")])
        self.peer.send("main", "reading", 3)
        self.assertEqual(messages[-1].target, "main")
        token.unsubscribe()
        with self.assertRaises(NoHandlerError):
            self.peer.send("main", "reading", 4)

    def test_preconnection_subscription_follows_rename_move_and_disconnect(self):
        calls = []
        token = self.peer.subscribe("tick", calls.append)
        self.peer.connect(self.host)
        self.peer.connect(self.host)
        self.peer.name = "meter"
        self.assertEqual(self.host.publish("tick"), 1)
        self.peer.disconnect()
        self.peer.disconnect()
        self.assertFalse(self.peer.closed)
        self.assertIsNone(self.peer.host)
        self.assertEqual(self.host.publish("tick"), 0)
        self.assertEqual(self.peer.send("meter", "tick"), 1)
        with Communicator() as other:
            self.peer.connect(other)
            self.host.close()
            self.assertEqual(other.publish("tick"), 1)
            self.assertEqual(other.request("read"), 23.5)
            token.unsubscribe()
            self.assertEqual(other.publish("tick"), 0)
            self.assertEqual(len(calls), 3)
            self.peer.host = None
        self.assertFalse(self.peer.closed)

    def test_change_groups_without_duplicate_or_stale_receivers(self):
        self.peer.connect(self.host)
        self.peer.aliases = "room"
        with Communicator() as other:
            entry = Communicator(host=other)
            self.peer.connect(entry)
            self.assertIs(self.peer.host, other)
            self.assertEqual(self.host.publish("read"), 0)
            self.assertEqual(other.publish("read"), 1)
            self.assertEqual(other.request("read", target="room"), 23.5)
            Communicator(host=self.host, name="room")
            self.host.close()
            self.assertFalse(self.peer.closed)
        self.assertTrue(self.peer.closed)

    def test_failed_updates_leave_old_addresses_and_subscriptions_intact(self):
        self.host.name = "app"
        self.host.aliases = ["control"]
        self.peer.name = "sensor"
        self.peer.aliases = ["room"]
        self.peer.connect(self.host)
        for name in ("", " ", "room"):
            with self.assertRaises(ValueError):
                self.peer.name = name
        for aliases in (["free", "sensor"], ["sensor"], ["  "]):
            with self.assertRaises(ValueError):
                self.peer.aliases = aliases
        with self.assertRaises(TypeError):
            self.peer.aliases = ["free", 12]
        self.assertEqual(self.peer.name, "sensor")
        self.assertEqual(self.peer.aliases, ("room",))
        self.assertEqual(self.host.request("read", target="room"), 23.5)
        Communicator(host=self.host, name="free")

    def test_move_joins_shared_address_and_unregisters_from_old_group(self):
        self.peer.connect(self.host)
        self.peer.name = "meter"
        self.peer.aliases = ["room", "common"]
        with Communicator(aliases=["common"]) as other:
            existing = Sensor()
            existing.value = 8
            existing.aliases = ["common", "meter"]
            existing.connect(other)
            self.peer.connect(other)
            self.assertEqual(self.host.publish("read"), 0)
            self.assertEqual(other.request_all("read", target="common"), [8, 23.5])
            self.assertEqual(other.request_all("read", target="meter"), [8, 23.5])
            self.peer.connect(self.host)
            self.assertEqual(other.request_all("read", target="common"), [8])
            self.assertEqual(self.host.request_all("read", target="common"), [23.5])

    def test_active_host_cannot_abandon_its_group(self):
        self.peer.connect(self.host)
        with Communicator() as other:
            with self.assertRaises(ValueError):
                self.host.connect(other)
            self.assertEqual(self.host.request("read"), 23.5)
            self.peer.disconnect()
            self.host.connect(other)
            self.assertIs(self.host.host, other)

    def test_closed_members_and_invalid_hosts(self):
        with self.assertRaises(TypeError):
            self.peer.connect(object())
        self.host.close()
        with self.assertRaises(ClosedError):
            self.peer.connect(self.host)
        self.assertEqual(self.peer.send(self.peer.name, "read"), 1)
        self.peer.close()
        with self.assertRaises(ClosedError):
            self.peer.name = "late"
        with self.assertRaises(ClosedError):
            self.peer.aliases = ["late"]
        with Communicator() as other, self.assertRaises(ClosedError):
            self.peer.connect(other)

    def test_simultaneous_opposite_moves_preserve_both_groups(self):
        self.peer.connect(self.host)
        with Communicator() as other, ThreadPoolExecutor(max_workers=2) as pool:
            second = Communicator(host=other)
            second.subscribe("value", lambda msg: 10)
            start = Barrier(2)

            def move(item, destination):
                start.wait(timeout=3)
                item.connect(destination)

            left = pool.submit(move, self.peer, other)
            right = pool.submit(move, second, self.host)
            left.result(timeout=3)
            right.result(timeout=3)
            self.assertEqual(self.host.request("value"), 10)
            self.assertEqual(other.request("read"), 23.5)
            self.assertEqual(self.host.publish("read"), 0)
            self.assertEqual(other.publish("value"), 0)
