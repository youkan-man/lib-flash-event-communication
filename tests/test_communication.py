import gc
import unittest
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError

from flash_event_communication import (
    ClosedError,
    Communicator,
    Message,
    NoHandlerError,
    on,
)


class Thermometer(Communicator):
    def __init__(self, host, name, temperature):
        self.temperature = temperature
        super().__init__(host=host, name=name)

    @on("temperature.get")
    def read(self, message):
        return self.temperature

    @on("temperature.poll")
    def reply(self, message):
        self.send(message.sender, "temperature.sample", self.temperature)


class Dashboard(Communicator):
    def __init__(self, **options):
        self.samples = []
        super().__init__(**options)

    @on("temperature.sample")
    def record(self, message: Message[float]):
        self.samples.append(message)


class CommunicationTests(unittest.TestCase):
    def setUp(self):
        self.host = Dashboard(name="host")
        self.addCleanup(self.host.close)

    def test_host_is_also_a_receiver_and_can_initiate_a_round_trip(self):
        Thermometer(self.host, "left", 21.2)
        Thermometer(self.host, "right", 23.1)
        observer = Dashboard(host=self.host)
        self.assertEqual(self.host.publish("temperature.poll"), 2)
        self.assertEqual(self.host.samples, [
            Message("temperature.sample", "left", 21.2, "host"),
            Message("temperature.sample", "right", 23.1, "host"),
        ])
        self.assertEqual(observer.samples, [])

    def test_peer_to_peer_reply_uses_only_sender_address(self):
        Thermometer(self.host, "left", 21.2)
        panel = Dashboard(host=self.host)
        self.assertEqual(panel.send("left", "temperature.poll"), 1)
        self.assertEqual(panel.samples, [
            Message("temperature.sample", "left", 21.2, panel.name),
        ])
        self.assertEqual(self.host.samples, [])

    def test_scopes_exact_topics_and_sender_exclusion(self):
        panel = Dashboard(host=self.host, name="display")
        with Dashboard(name="host") as other:
            remote = Dashboard(host=other, name="display")
            self.assertEqual(panel.publish("temperature"), 0)
            self.assertEqual(panel.publish("temperature.sample", 1), 1)
            self.assertEqual(panel.samples, [])
            self.assertEqual(self.host.samples, [Message("temperature.sample", "display", 1)])
            self.assertEqual(other.samples, [])
            self.assertEqual(remote.samples, [])
            self.assertEqual(panel.send("display", "temperature.sample", 2), 1)
            self.assertEqual(panel.samples[0].payload, 2)

    def test_message_envelope_is_frozen_and_payload_is_passed_through(self):
        payload = {"value": 2}
        Communicator(host=self.host).publish("temperature.sample", payload)
        message = self.host.samples[0]
        self.assertIs(message.payload, payload)
        with self.assertRaises(FrozenInstanceError):
            message.topic = "changed"

    def test_request_calls_only_the_first_matching_handler(self):
        left = Thermometer(self.host, "left", 21.2)
        self.assertEqual(self.host.request("temperature.get"), 21.2)
        Thermometer(self.host, "right", 23.1)
        self.assertIsNone(self.host.request("temperature.poll"))
        self.assertEqual(self.host.samples, [
            Message("temperature.sample", "left", 21.2, "host"),
        ])
        self.assertEqual(self.host.request_all("temperature.get"), [21.2, 23.1])
        self.assertEqual(self.host.request("temperature.get", target="right"), 23.1)
        with left.subscribe("temperature.get", self.fail):
            self.assertEqual(self.host.request("temperature.get", target="left"), 21.2)
        self.assertEqual(self.host.request("temperature.get", target="left"), 21.2)

    def test_missing_recipients_do_not_fall_back_to_broadcast(self):
        peer = Dashboard(host=self.host)
        with self.assertRaises(NoHandlerError):
            self.host.request("missing")
        with self.assertRaises(NoHandlerError):
            self.host.send(peer.name, "missing")
        with self.assertRaises(NoHandlerError):
            self.host.send("absent", "temperature.sample")
        with self.assertRaises(NoHandlerError):
            self.host.request("temperature.sample", target="absent")
        with self.assertRaises(TypeError):
            self.host.send(None, "temperature.sample")
        self.assertEqual(peer.samples, [])

    def test_handler_returning_none_is_a_valid_response(self):
        peer = Communicator(host=self.host)
        self.assertIsNone(peer.request("temperature.sample", 0))
        self.assertEqual(self.host.samples[0].payload, 0)

    def test_runtime_subscriptions_are_independent_and_idempotent(self):
        calls = []
        peer = Communicator(host=self.host)
        first = peer.subscribe("tick", calls.append)
        with peer.subscribe("tick", calls.append):
            self.assertEqual(self.host.publish("tick"), 2)
            first.unsubscribe()
            first.unsubscribe()
            self.assertEqual(self.host.publish("tick"), 1)
        self.assertEqual(self.host.publish("tick"), 0)
        self.assertEqual(len(calls), 3)

    def test_subscriptions_are_snapshotted_before_delivery(self):
        calls = []
        peer = Communicator(host=self.host)

        def replace(message):
            calls.append("first")
            subscription.unsubscribe()
            peer.subscribe("tick", lambda msg: calls.append("next"))

        peer.subscribe("tick", replace)
        subscription = peer.subscribe("tick", lambda msg: calls.append("second"))
        self.host.publish("tick")
        self.assertEqual(calls, ["first", "second"])
        self.host.publish("tick")
        self.assertEqual(calls, ["first", "second", "first", "next"])

    def test_handler_can_wait_for_another_thread_using_the_same_host(self):
        peer = Communicator(host=self.host)
        with ThreadPoolExecutor(max_workers=1) as pool:
            def callback(message):
                return pool.submit(peer.publish, "temperature.sample", 19).result(timeout=3)

            peer.subscribe("work", callback)
            self.assertEqual(self.host.request("work"), 1)
        self.assertEqual(self.host.samples[0].payload, 19)

    def test_notification_failures_do_not_skip_other_receivers(self):
        def broken(message):
            raise ValueError("bad sample")

        for name in ("a", "b"):
            Communicator(host=self.host, name=name).subscribe("temperature.sample", broken)
        observer = Dashboard(host=self.host)
        with self.assertRaises(ExceptionGroup) as caught:
            self.host.publish("temperature.sample", 7)
        self.assertEqual(observer.samples[0].payload, 7)
        self.assertEqual(len(caught.exception.exceptions), 2)
        self.assertIn("'a'", caught.exception.exceptions[0].__notes__[0])
        with self.assertRaisesRegex(ValueError, "bad sample"):
            self.host.request("temperature.sample", target="a")

    def test_inherited_methods_obey_overrides_and_stacked_decorators(self):
        class Derived(Dashboard):
            @property
            def unrelated(self):
                raise AssertionError("property must not run at registration")

            def record(self, message):
                self.samples.append(message.payload * 2)

            @on("start")
            @on("start")
            @on("resume")
            def run(self, message):
                return message.topic

        child = Derived(host=self.host)
        self.assertEqual(self.host.publish("temperature.sample", 1), 1)
        self.assertEqual(child.samples, [2])
        self.assertEqual(self.host.request("start"), "start")
        self.assertEqual(self.host.request("resume"), "resume")

    def test_duplicate_and_invalid_names_or_topics(self):
        with self.assertRaises(TypeError):
            Communicator(host=object())
        other = Dashboard(host=self.host, name="host")
        self.assertEqual(self.host.send("host", "temperature.sample", 7), 2)
        self.assertEqual(self.host.samples, other.samples)
        other.close()
        with self.assertRaises(ValueError):
            Communicator(host=self.host, name=" ")
        with self.assertRaises(ValueError):
            self.host.publish("")
        with self.assertRaises(ValueError):
            on("  ")
        with self.assertRaises(TypeError):
            self.host.subscribe("invalid", None)
        first = Communicator(host=self.host)
        second = Communicator(host=first)
        self.assertNotEqual(first.name, second.name)
        self.assertEqual(second.publish("temperature.sample"), 1)

    def test_reusing_a_name_is_safe_after_close(self):
        with Communicator(host=self.host, name="worker") as original:
            token = original.subscribe("work", self.fail)
        replacement = Communicator(host=self.host, name="worker")
        replacement.subscribe("work", lambda msg: 42)
        original.close()
        token.unsubscribe()
        self.assertEqual(self.host.request("work"), 42)
        with self.assertRaises(ClosedError):
            original.publish("work")
        with self.assertRaises(ClosedError):
            Communicator(host=original)

    def test_closed_member_not_retained_by_host_or_token(self):
        peer = Dashboard(host=self.host)
        token = peer.subscribe("work", peer.record)
        reference = weakref.ref(peer)
        peer.close()
        del peer
        gc.collect()
        self.assertIsNone(reference())
        token.unsubscribe()
        self.assertEqual(self.host.publish("temperature.sample"), 0)

    def test_host_closes_whole_group(self):
        peer = Dashboard(host=self.host)
        token = peer.subscribe("tick", self.fail)
        self.host.close()
        self.host.close()
        token.unsubscribe()
        self.assertTrue(peer.closed)
        self.assertTrue(self.host.closed)
        with self.assertRaises(ClosedError):
            peer.subscribe("tick", self.fail)
        with self.assertRaises(ClosedError):
            peer.send("host", "temperature.sample")
        with self.assertRaises(ClosedError):
            Communicator(host=self.host)
