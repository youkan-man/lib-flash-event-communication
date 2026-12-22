import gc
import unittest
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import Literal

from flash_event_communication import ClosedError, Communicator, NoHandlerError, on


class Sensor(Communicator):
    @on("sample.get", unpack=True)
    def read(self, offset: int = 0) -> int:
        return 21 + offset

    @on(b"\x01")
    def poll(self, message):
        self.send(message.sender, "sample.ready", self.name)

    @on("sample.async", unpack=True)
    async def read_async(self, *, scale=1):
        return 21 * scale


class Display(Communicator[Literal["sample.get", b"\x01", "sample.async"]]):
    def __init__(self):
        self.readings = []
        super().__init__()

    @on("sample.ready", unpack=True)
    def record(self, sender):
        self.readings.append(sender)


class DefaultGroupTests(unittest.TestCase):
    def test_two_peers_without_host_or_connect(self):
        with Sensor() as sensor, Display() as display:
            self.assertIsNone(sensor.host)
            self.assertIsNone(display.host)
            self.assertEqual(display.request("sample.get", 2), 23)
            self.assertEqual(display.send(sensor.name, b"\x01"), 1)
            self.assertEqual(display.readings, [sensor.name])
            self.assertEqual(sensor.publish("sample.ready", 20), 1)
            self.assertEqual(display.readings, [sensor.name, 20])

    def test_shared_aliases_and_independent_lifetimes(self):
        with Display() as display, Sensor() as second:
            with Sensor() as first:
                first.name = "first"
                second.name = "second"
                first.aliases = second.aliases = [b"\x10", "room"]
                self.assertEqual(display.send("room", b"\x01"), 2)
                self.assertEqual(display.readings, ["first", "second"])
                self.assertEqual(
                    display.request_all("sample.get", target=b"\x10"), [21, 21]
                )
            self.assertFalse(second.closed)
            self.assertEqual(display.request_all("sample.get", target="room"), [21])
            display.close()
            self.assertFalse(second.closed)
            with Display() as replacement:
                self.assertEqual(replacement.request("sample.get"), 21)

    def test_default_registration_does_not_retain_objects(self):
        with Display() as display:
            sensor = Sensor(aliases="temporary")
            subscription = sensor.subscribe("extra", sensor.read, unpack=True)
            reference = weakref.ref(sensor)
            self.assertEqual(display.request("extra"), 21)
            del sensor
            gc.collect()
            self.assertIsNone(reference())
            subscription.unsubscribe()
            self.assertEqual(display.request_all("sample.get"), [])
            self.assertEqual(display.request_all("extra", target="temporary"), [])

    def test_disconnect_and_return_to_default_preserve_subscriptions(self):
        with Sensor() as sensor, Display() as display:
            token = sensor.subscribe("extra", lambda message: 12)
            sensor.disconnect()
            self.assertEqual(display.request_all("sample.get"), [])
            with self.assertRaises(NoHandlerError):
                display.send(sensor.name, b"\x01")
            sensor.connect()
            sensor.connect()
            self.assertEqual(display.request_all("sample.get"), [21])
            self.assertEqual(display.request_all("extra"), [12])
            token.unsubscribe()
            self.assertEqual(display.request_all("extra"), [])
            sensor.close()
            with self.assertRaises(ClosedError):
                sensor.connect()

    def test_private_connection_moves_only_the_two_participants(self):
        with Display() as public, Sensor() as shared:
            with Display() as panel:
                private = Sensor()
                self.assertEqual(public.request_all("sample.get"), [21, 21])
                private.connect(panel)
                self.assertIs(private.host, panel)
                self.assertEqual(panel.request_all("sample.get"), [21])
                self.assertEqual(public.request_all("sample.get"), [21])
                with self.assertRaises(NoHandlerError):
                    public.send(private.name, b"\x01")
                with self.assertRaises(NoHandlerError):
                    panel.send(shared.name, b"\x01")
            self.assertTrue(private.closed)
            self.assertEqual(public.request("sample.get"), 21)

    def test_explicit_host_at_creation_can_be_an_existing_participant(self):
        with Display() as panel, Display() as public:
            sensor = Sensor(host=panel)
            self.assertEqual(public.request_all("sample.get"), [])
            self.assertEqual(panel.request("sample.get"), 21)
            sensor.connect()
            self.assertEqual(panel.request_all("sample.get"), [])
            self.assertEqual(public.request("sample.get"), 21)
            sensor.close()

    def test_default_peers_can_live_on_different_threads(self):
        with (
            Display() as display,
            ThreadPoolExecutor(max_workers=1) as executor,
            executor.submit(Sensor).result(timeout=3) as sensor,
        ):
            self.assertEqual(display.request("sample.get"), 21)
            self.assertEqual(
                executor.submit(sensor.publish, "sample.ready", 9).result(timeout=3),
                1,
            )
            self.assertEqual(display.readings, [9])


class AsyncDefaultGroupTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_peers_without_host(self):
        with Display() as display, Sensor() as sensor:
            self.assertEqual(await display.arequest("sample.async", scale=2), 42)
            self.assertEqual(await display.arequest_all("sample.async"), [21])
            self.assertEqual(await display.asend(sensor.name, b"\x01"), 1)
            self.assertEqual(await display.apublish(b"\x01"), 1)
            self.assertEqual(display.readings, [sensor.name, sensor.name])
