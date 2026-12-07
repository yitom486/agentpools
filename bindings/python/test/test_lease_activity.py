import asyncio
import os
import time
import unittest
from pathlib import Path

from agentpools import AgentPool


ROOT = Path(__file__).resolve().parents[3]
MOCK = ROOT / "target" / "debug" / ("mock_runtime.exe" if os.name == "nt" else "mock_runtime")


def codex_pool() -> AgentPool:
    return AgentPool({
        "apiVersion": 2,
        "agents": [
            {
                "runtime": "codexAppServer",
                "program": str(MOCK),
                "args": ["codex"],
                "cwd": str(ROOT),
                "model": "test-small-model",
                "effort": "low",
            }
        ],
    })


@unittest.skipUnless(MOCK.exists(), "build the agentpools-runtime mock binary before integration tests")
class LeaseActivityTests(unittest.IsolatedAsyncioTestCase):
    async def test_drain_events_reports_turn_lifecycle_and_acp_details(self):
        async with codex_pool() as pool:
            async with await pool.acquire() as lease:
                self.assertEqual(lease.drain_events(), [])
                response = await lease.ask("hello")
                self.assertIn("codex:hello", response["text"])
                events = lease.drain_events()
                kinds = [event["kind"] for event in events]
                self.assertIn("turn_started", kinds)
                self.assertIn("turn_ended", kinds)
                self.assertTrue(all(isinstance(event["atMs"], int) for event in events))
                self.assertEqual(lease.drain_events(), [])

        async with AgentPool({
            "apiVersion": 2,
            "agents": [
                {
                    "runtime": "acp",
                    "program": str(MOCK),
                    "args": ["acp"],
                    "cwd": str(ROOT),
                }
            ],
        }) as acp_pool:
            async with await acp_pool.acquire() as lease:
                res = await lease.ask("inspect")
                self.assertEqual(res["text"], "mock:inspect")
                details = [event.get("detail") for event in lease.drain_events()]
                self.assertIn("thought", details)
                self.assertIn("tool_call: search_docs", details)
                self.assertIn("usage_update", details)

    async def test_cancel_on_idle_lease_is_noop(self):
        async with codex_pool() as pool:
            async with await pool.acquire() as lease:
                lease.cancel()
                res = await lease.ask("hello")
                self.assertIn("codex:hello", res["text"])

    async def test_cancel_interrupts_active_ask_and_keeps_lease_reusable(self):
        async with codex_pool() as pool:
            async with await pool.acquire() as lease:
                started = time.monotonic()
                pending = asyncio.create_task(lease.ask("wait:hello"))
                await asyncio.sleep(0.3)
                lease.cancel()
                with self.assertRaisesRegex(RuntimeError, r"[Cc]ancel"):
                    await pending
                self.assertLess(time.monotonic() - started, 2.5)
                kinds = [event["kind"] for event in lease.drain_events()]
                self.assertIn("cancelled", kinds)
                res = await lease.ask("again")
                self.assertIn("codex:again", res["text"])

    async def test_task_cancel_during_ask_propagates_to_runtime_and_allows_finish(self):
        async with codex_pool() as pool:
            lease = await pool.acquire()
            try:
                started = time.monotonic()
                task = asyncio.create_task(lease.ask("wait:hello"))
                await asyncio.sleep(0.3)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertLess(time.monotonic() - started, 2.5)
            finally:
                await lease.finish()

    async def test_stream_yields_deltas_across_runtimes_and_early_break_cancels(self):
        async with AgentPool({
            "apiVersion": 2,
            "agents": [
                {"runtime": "codexAppServer", "program": str(MOCK), "args": ["codex"], "cwd": str(ROOT)},
                {"runtime": "piRpc", "program": str(MOCK), "args": ["pi"], "cwd": str(ROOT)},
                {"runtime": "acp", "program": str(MOCK), "args": ["acp"], "cwd": str(ROOT)},
            ],
        }) as pool:
            for index, expected in ((0, "codex:hello:1"), (1, "pi:hello:1"), (2, "mock:hello")):
                async with await pool.acquire(index) as lease:
                    events = []
                    async for event in lease.stream("hello"):
                        events.append(event)
                    self.assertEqual(events[0]["kind"], "turn_started")
                    self.assertEqual(events[-1]["kind"], "turn_ended")
                    text = "".join(e["text"] for e in events if e["kind"] == "text_delta")
                    self.assertEqual(text, expected)
                    if index == 2:
                        self.assertTrue(any(e["kind"] == "thought_delta" for e in events))
                        self.assertTrue(any(e["kind"] == "tool_call" for e in events))
                        self.assertTrue(any(e["kind"] == "usage" and e["data"]["totalTokens"] == 19 for e in events))

        async with codex_pool() as pool:
            async with await pool.acquire() as lease:
                started = time.monotonic()
                seen = []
                async for event in lease.stream("wait:hello"):
                    seen.append(event["kind"])
                    if event["kind"] == "turn_started":
                        break
                self.assertEqual(seen, ["turn_started"])
                self.assertLess(time.monotonic() - started, 2.5)
                res = await lease.ask("again")
                self.assertIn("codex:again", res["text"])


if __name__ == "__main__":
    unittest.main()
