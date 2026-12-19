import unittest

from flash_event_communication import (
    AmbiguousHandlerError,
    ClosedError,
    Communicator,
    Message,
    NoHandlerError,
    on,
)


class Receiver(Communicator):
    @on("read")
    def read(self, message):
        return message

    @on("ping")
    def ping(self, message):
        self.send(message.sender, "pong", message.target)


class AliasTests(unittest.TestCase):
    def setUp(self):
        self.host = Communicator(name="app", aliases=["main", "親"])
        self.addCleanup(self.host.close)
        self.peer = Receiver(host=self.host, name="device", aliases=["room", "室内"])

    def test_send_request_and_reply_preserve_addresses(self):
        replies = []
        self.host.subscribe("pong", replies.append)
        for target in ("device", "room", "室内"):
            with self.subTest(target=target):
                self.assertEqual(self.host.send(target, "ping"), 1)
                self.assertEqual(replies[-1], Message("pong", "device", target, "app"))
                self.assertEqual(
                    self.host.request("read", target=target),
                    Message("read", "app", None, target),
                )
        self.peer.send("親", "pong", 1)
        self.assertEqual(replies[-1], Message("pong", "device", 1, "親"))

    def test_no_duplicated_delivery_or_false_ambiguity(self):
        self.assertEqual(self.host.publish("read"), 1)
        self.assertIsNone(self.host.request("read").target)
        self.assertEqual(self.peer.publish("read"), 0)
        self.assertEqual(self.peer.send("room", "read"), 1)
        Receiver(host=self.host, name="other", aliases=["outdoors"])
        with self.assertRaises(AmbiguousHandlerError):
            self.host.request("read")
        self.assertEqual(self.host.request("read", target="room").target, "room")
        self.assertEqual(self.host.publish("read"), 2)

    def test_runtime_subscription_and_alias_lifetimes_are_independent(self):
        calls = []
        with self.peer.subscribe("log", calls.append):
            self.peer.add_alias("new")
            self.peer.add_alias("new")
            self.assertEqual(self.peer.aliases, ("room", "室内", "new"))
            self.host.send("new", "log")
            self.peer.remove_alias("new")
            self.peer.remove_alias("new")
            with self.assertRaises(NoHandlerError):
                self.host.send("new", "log")
            self.host.send("room", "log")
        self.assertEqual([m.target for m in calls], ["new", "room"])
        with self.assertRaises(NoHandlerError):
            self.host.send("room", "log")
        self.assertEqual(self.peer.aliases, ("room", "室内"))

    def test_collisions_reject_the_whole_registration(self):
        with self.assertRaises(ValueError):
            Receiver(host=self.host, name="free", aliases=["also-free", "room"])
        with self.assertRaises(ValueError):
            Receiver(host=self.host, name="room")
        with self.assertRaises(ValueError):
            Receiver(host=self.host, name="free", aliases=["device"])
        with self.assertRaises(ValueError):
            Receiver(host=self.host, name="free", aliases=["free"])
        with self.assertRaises(ValueError):
            self.peer.add_alias("main")
        with self.assertRaises(ValueError):
            self.peer.add_alias("device")
        self.assertEqual(self.host.publish("read"), 1)
        Receiver(host=self.host, name="free", aliases=["also-free"])
        self.assertEqual(self.host.send("also-free", "read"), 1)

    def test_alias_transfer_and_reuse_after_close(self):
        other = Receiver(host=self.host, name="second")
        other.remove_alias("room")
        self.assertEqual(self.host.send("room", "read"), 1)
        self.peer.remove_alias("room")
        other.add_alias("room")
        self.peer.close()
        with self.assertRaises(ClosedError):
            self.peer.remove_alias("room")
        with self.assertRaises(ClosedError):
            self.peer.add_alias("late")
        self.assertEqual(self.host.send("room", "read"), 1)
        with self.assertRaises(NoHandlerError):
            self.host.request("read", target="室内")
        other.add_alias("室内")
        other.add_alias("device")
        self.assertEqual(self.host.send("室内", "read"), 1)
        self.assertEqual(self.host.send("device", "read"), 1)

    def test_aliases_are_scoped_to_the_host(self):
        with Communicator(aliases=["main"]) as other:
            receiver = Communicator(host=other, aliases=["room"])
            receiver.subscribe("read", lambda msg: "different group")
            self.assertEqual(other.request("read", target="room"), "different group")
            self.assertIsInstance(self.host.request("read", target="room"), Message)

    def test_alias_validation_and_defensive_copy(self):
        aliases = ["primary", "primary", "backup"]
        receiver = Receiver(host=self.host, aliases=aliases)
        aliases.clear()
        self.assertEqual(receiver.aliases, ("primary", "backup"))
        self.assertEqual(self.host.send("primary", "read"), 1)
        single = Receiver(host=self.host, aliases="single")
        self.assertEqual(single.aliases, ("single",))
        with self.assertRaises(TypeError):
            Receiver(host=self.host, aliases=["valid", 3])
        with self.assertRaises(ValueError):
            Receiver(host=self.host, aliases=["valid", " "])
        with self.assertRaises(ValueError):
            receiver.add_alias("")
        with self.assertRaises(TypeError):
            receiver.remove_alias(None)
        receiver.add_alias("valid")

    def test_alias_changes_only_affect_later_messages(self):
        calls = []
        self.peer.subscribe("move", lambda msg: self.peer.remove_alias(msg.target))
        self.peer.subscribe("move", calls.append)
        self.assertEqual(self.host.send("room", "move"), 2)
        self.assertEqual(calls[0].target, "room")
        with self.assertRaises(NoHandlerError):
            self.host.send("room", "move")
