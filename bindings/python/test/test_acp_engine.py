import asyncio
import json
import os
import tempfile
import time
import unittest
from pathlib import Path

from agentpools import AgentPool


ROOT = Path(__file__).resolve().parents[3]
MOCK_ENGINE = (
    ROOT
    / "target"
    / "debug"
    / ("agentpools-acp-engine-mock.exe" if os.name == "nt" else "agentpools-acp-engine-mock")
)


def read_log(log_path: Path) -> list[dict]:
    return [
        json.loads(line)
        for line in log_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


@unittest.skipUnless(
    MOCK_ENGINE.exists(),
    "build agentpools-acp-engine-mock before running integration tests",
)
class AcpEngineTests(unittest.IsolatedAsyncioTestCase):
    async def test_fresh_import(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "fresh.log"
            async with AgentPool({
                "apiVersion": 2,
                "agents": [{"runtime": "acpEngine", "program": str(MOCK_ENGINE), "cwd": tmp,
                            "engineRuntime": "codex-native", "env": {"AGENTPOOLS_MOCK_LOG": str(log)}}],
            }) as pool:
                for fresh in (False, True, False):
                    async with await pool.acquire(fresh=fresh) as lease:
                        await lease.ask("first")
                        await lease.ask("second")
            self.assertEqual(sum(e["method"] == "session/open" for e in read_log(log)), 3)

    async def test_default_shared_process_parallel_and_explicit_multiprocess(self):
        with tempfile.TemporaryDirectory() as tmp:
            shared_log = Path(tmp) / "shared.log"
            isolated_log = Path(tmp) / "isolated.log"

            async with AgentPool({
                "apiVersion": 2,
                "maxQueued": 8,
                "agents": [
                    {
                        "runtime": "acpEngine",
                        "program": str(MOCK_ENGINE),
                        "cwd": tmp,
                        "engineRuntime": "codex-acp",
                        "env": {"AGENTPOOLS_MOCK_LOG": str(shared_log)},
                        "model": "gpt-5.4",
                        "effort": "high",
                        "mode": "code",
                    },
                    {
                        "runtime": "acpEngine",
                        "program": str(MOCK_ENGINE),
                        "cwd": tmp,
                        "engineRuntime": "codex-acp",
                        "env": {"AGENTPOOLS_MOCK_LOG": str(shared_log)},
                    },
                ],
            }) as pool:
                l0, l1 = await asyncio.gather(pool.acquire(0), pool.acquire(1))
                try:
                    started = time.monotonic()
                    r0, r1 = await asyncio.gather(
                        l0.ask("sleep:250:one"),
                        l1.ask("sleep:250:two"),
                    )
                    elapsed = time.monotonic() - started
                    self.assertEqual(r0["text"], "eng:one")
                    self.assertEqual(r1["text"], "eng:two")
                    self.assertLess(elapsed, 0.48)
                finally:
                    await l0.finish()
                    await l1.finish()

            shared_entries = read_log(shared_log)
            self.assertEqual(len({e["pid"] for e in shared_entries}), 1)
            self.assertEqual(
                sum(1 for e in shared_entries if e.get("method") == "client/connect"),
                1,
            )

            async with AgentPool({
                "apiVersion": 2,
                "sharedProcess": False,
                "agents": [
                    {
                        "runtime": "acpEngine",
                        "program": str(MOCK_ENGINE),
                        "cwd": tmp,
                        "env": {"AGENTPOOLS_MOCK_LOG": str(isolated_log)},
                    },
                    {
                        "runtime": "acpEngine",
                        "program": str(MOCK_ENGINE),
                        "cwd": tmp,
                        "env": {"AGENTPOOLS_MOCK_LOG": str(isolated_log)},
                    },
                ],
            }) as iso_pool:
                i0, i1 = await asyncio.gather(iso_pool.acquire(0), iso_pool.acquire(1))
                try:
                    self.assertEqual((await i0.ask("a"))["text"], "eng:a")
                    self.assertEqual((await i1.ask("b"))["text"], "eng:b")
                finally:
                    await i0.finish()
                    await i1.finish()

            iso_entries = read_log(isolated_log)
            self.assertEqual(len({e["pid"] for e in iso_entries}), 2)

    async def test_streaming_early_break_and_permissions(self):
        with tempfile.TemporaryDirectory() as tmp:
            async with AgentPool({
                "apiVersion": 2,
                "agents": [
                    {
                        "runtime": "acpEngine",
                        "program": str(MOCK_ENGINE),
                        "cwd": tmp,
                        "autoApprovePermissions": True,
                    }
                ],
            }) as pool:
                async with await pool.acquire() as lease:
                    events = []
                    async for event in lease.stream("hello"):
                        events.append(event)
                    text = "".join(
                        e.get("text", "") for e in events if e["kind"] == "text_delta"
                    )
                    self.assertEqual(text, "eng:hello")
                    self.assertEqual(events[0]["kind"], "turn_started")
                    self.assertEqual(events[-1]["kind"], "turn_ended")

                    self.assertEqual(
                        (await lease.ask("perm:shell"))["text"],
                        "perm:selected:opt-allow",
                    )
                    self.assertEqual(
                        (await lease.ask("perm-nonauto:shell"))["text"],
                        "perm:cancelled",
                    )

                    started = time.monotonic()
                    async for event in lease.stream("wait:stop"):
                        if event["kind"] == "turn_started":
                            break
                    self.assertLess(time.monotonic() - started, 2.0)
                    self.assertEqual((await lease.ask("resumed"))["text"], "eng:resumed")
