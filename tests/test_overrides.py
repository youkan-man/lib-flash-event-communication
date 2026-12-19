import unittest

from flash_event_communication import (
    Communicator,
    Message,
    NoHandlerError,
    on,
)


class Reader(Communicator):
    @on("read")
    @on(b"\x01", unpack=True)
    def read(self, value):
        return "parent", value


class OverrideTests(unittest.TestCase):
    def setUp(self):
        self.host = Communicator(name="host")
        self.addCleanup(self.host.close)

    def test_override_inherits_each_topic_and_its_argument_mode(self):
        class Child(Reader):
            def read(self, value):
                return "child", value

        Child(host=self.host, name="child")
        Reader(host=self.host, name="parent")
        self.assertEqual(
            self.host.request("read", 7, target="child"),
            ("child", Message("read", "host", 7, "child")),
        )
        self.assertEqual(self.host.request(b"\x01", 8, target="child"), ("child", 8))
        self.assertEqual(self.host.request(b"\x01", 9, target="parent"), ("parent", 9))

    def test_redecorating_replaces_parent_topics_and_unpack_mode(self):
        class Child(Reader):
            @on("read", unpack=True)
            def read(self, value):
                return "child", value

        class Grandchild(Child):
            def read(self, value):
                return "grandchild", value

        Grandchild(host=self.host)
        self.assertEqual(self.host.request("read", 42), ("grandchild", 42))
        with self.assertRaises(NoHandlerError):
            self.host.request(b"\x01", 42)

    def test_super_and_diamond_inheritance_invoke_each_method_once(self):
        class Left(Reader):
            def read(self, value):
                return ("left", *super().read(value))

        class Right(Reader):
            def read(self, value):
                return ("right", *super().read(value))

        class Child(Left, Right):
            def read(self, value):
                return ("child", *super().read(value))

        Child(host=self.host)
        self.assertEqual(
            self.host.request(b"\x01", 5), ("child", "left", "right", "parent", 5)
        )

    def test_unrelated_method_with_same_topic_remains_a_separate_listener(self):
        calls = []

        class Child(Reader):
            def read(self, value):
                calls.append("override")

            @on("read")
            def observe(self, message):
                calls.append("observer")

        Child(host=self.host, name="child")
        self.assertIsNone(self.host.request("read"))
        self.assertEqual(calls, ["override"])
        calls.clear()
        self.assertEqual(self.host.request_all("read", target="child"), [None, None])
        self.assertEqual(calls, ["override", "observer"])
        calls.clear()
        self.assertEqual(self.host.send("child", "read"), 2)
        self.assertEqual(calls, ["override", "observer"])

    def test_property_masks_registration_without_running_getter(self):
        class Child(Reader):
            @property
            def read(self):
                raise AssertionError("registration must not evaluate properties")

        Child(host=self.host)
        self.assertEqual(self.host.publish("read"), 0)


class AsyncOverrideTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_implementation_inherits_unpacked_arguments(self):
        class Parent(Communicator):
            @on("calculate", unpack=True)
            async def calculate(self, value, *, scale):
                return value * scale

        class Child(Parent):
            async def calculate(self, value, *, scale):
                return await super().calculate(value, scale=scale) + 1

        with Communicator() as host:
            Child(host=host)
            self.assertEqual(await host.arequest("calculate", 5, scale=3), 16)
            with self.assertRaises(TypeError):
                host.publish("calculate", 5, scale=3)
