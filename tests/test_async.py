import asyncio
import unittest

from flash_event_communication import (
    Communicator,
    Message,
    NoHandlerError,
    on,
)


class Worker(Communicator):
    @on("double")
    async def double(self, message: Message[int]) -> int:
        await asyncio.sleep(0)
        return message.payload * 2

    @on("echo")
    async def echo(self, message: Message[str]) -> None:
        await self.asend(message.sender, "reply", message.payload)


class AsyncTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.host = Communicator(name="app")
        self.addCleanup(self.host.close)
        self.worker = Worker(host=self.host, name="worker")

    async def test_request_and_directed_reply(self):
        self.assertEqual(await self.host.arequest("double", 21), 42)
        inbox = []
        self.host.subscribe("reply", inbox.append)
        self.assertEqual(await self.host.asend("worker", "echo", "hello"), 1)
        self.assertEqual(inbox, [Message("reply", "worker", "hello", "app")])
        self.worker.subscribe("sync", lambda msg: 7)
        self.assertEqual(await self.host.arequest("sync"), 7)

    async def test_aliases_for_async_requests_and_directed_replies(self):
        worker = Worker(host=self.host, name="second", aliases=["helper", "計算係"])
        self.assertEqual(await self.host.arequest("double", 21, target="計算係"), 42)
        inbox = []
        self.host.subscribe("reply", inbox.append)
        self.assertEqual(await self.host.asend("helper", "echo", "ok"), 1)
        self.assertEqual(inbox, [Message("reply", "second", "ok", "app")])
        worker.remove_alias("helper")
        with self.assertRaises(NoHandlerError):
            await self.host.asend("helper", "echo", "late")
        self.assertEqual(await self.host.apublish("double", 4), 2)

    async def test_async_request_selects_first_or_all_handlers(self):
        other = Worker(host=self.host)
        self.assertEqual(await self.host.arequest("double", 5), 10)
        self.assertEqual(await self.host.arequest_all("double", 5), [10, 10])
        with self.assertRaises(NoHandlerError):
            await self.host.arequest("absent")
        with self.assertRaises(TypeError):
            await self.host.asend(None, "double", 7)
        self.assertEqual(await self.host.arequest("double", 5, target=other.name), 10)

    async def test_sync_and_async_notifications_are_ordered(self):
        calls = []

        async def receive(message):
            await asyncio.sleep(0)
            calls.append(2)

        self.worker.subscribe("tick", lambda message: calls.append(1))
        self.worker.subscribe("tick", receive)
        self.worker.subscribe("tick", lambda message: calls.append(3))
        self.assertEqual(await self.host.apublish("tick"), 3)
        self.assertEqual(calls, [1, 2, 3])

    async def test_sync_notification_detects_coroutine_before_dispatch(self):
        calls = []
        self.worker.subscribe("tick", calls.append)
        self.worker.subscribe("tick", self.worker.double)
        with self.assertRaisesRegex(TypeError, "apublish"):
            self.host.publish("tick", 4)
        self.assertEqual(calls, [])
        with self.assertRaises(TypeError):
            self.host.request("double", 4)
        with self.assertRaises(TypeError):
            self.host.send("worker", "echo", "hello")

    async def test_sync_wrapper_returning_coroutine(self):
        self.worker.subscribe("wrapped", lambda msg: self.worker.double(msg))
        with self.assertRaises(TypeError):
            self.host.request("wrapped", 1)
        self.assertEqual(await self.host.arequest("wrapped", 5), 10)

    async def test_async_notification_failures_and_request_errors(self):
        async def fail(message):
            raise ValueError("test")

        calls = []
        self.worker.subscribe("tick", fail)
        self.worker.subscribe("tick", calls.append)
        with self.assertRaises(ExceptionGroup) as caught:
            await self.host.apublish("tick")
        self.assertEqual(len(calls), 1)
        self.assertIsInstance(caught.exception.exceptions[0], ValueError)
        self.worker.subscribe("fail", fail)
        with self.assertRaises(ValueError):
            await self.host.arequest("fail")

    async def test_task_cancellation_propagates(self):
        started = asyncio.Event()

        async def wait(message):
            started.set()
            await asyncio.Event().wait()

        self.worker.subscribe("wait", wait)
        task = asyncio.create_task(self.host.apublish("wait"))
        await asyncio.wait_for(started.wait(), timeout=2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
