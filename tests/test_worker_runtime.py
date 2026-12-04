"""Worker-side control plane: drain commands, master death, heartbeats.

The server itself is not started here - these tests cover the supervisor
protocol in isolation, which is where a wrong deadline or a missed EOF turns
into lost requests.
"""

from __future__ import annotations

import asyncio
import os
import socket
import time
import unittest

from keel.config.snapshot import Config
from keel.supervisor.control import FrameDecoder, HeartbeatState, Message, Peer
from keel.supervisor.spawn import WorkerSpec
from keel.runtime.worker import WorkerRuntime, config_from_spec


async def noop_app(scope, receive, send):  # pragma: no cover - never invoked
    pass


class Harness:
    def __init__(self, loop, config: Config) -> None:
        self.loop = loop
        ctl_master, ctl_worker = socket.socketpair()
        hb_master, hb_worker = socket.socketpair()
        for sock in (ctl_master, ctl_worker, hb_master, hb_worker):
            sock.setblocking(False)
        self.ctl_master = Peer(ctl_master, name="master.ctl")
        self.hb_master = Peer(hb_master, name="master.hb")
        self.hb_decoder = FrameDecoder()
        self.spec = WorkerSpec(
            wid=1,
            generation=1,
            config=config.to_dict(),
            config_path=None,
            app="tests.fake:app",
            master_pid=os.getpid(),
        )
        self.runtime = WorkerRuntime(
            self.spec,
            config,
            noop_app,
            None,
            Peer(ctl_worker, name="worker.ctl"),
            Peer(hb_worker, name="worker.hb"),
            loop,
        )
        self.task = loop.create_task(self.runtime._control_loop())

    async def send(self, kind: int, payload: dict) -> None:
        self.ctl_master.send_json(kind, payload)
        await asyncio.sleep(0.05)

    async def close(self) -> None:
        self.task.cancel()
        try:
            await self.task
        except (asyncio.CancelledError, Exception):
            pass
        self.runtime.ctl.close()
        self.runtime.hb.close()
        self.ctl_master.close()
        self.hb_master.close()


def config(**overrides) -> Config:
    base = dict(workers=2, lifespan=False, heartbeat_interval=0.2, graceful_timeout=30.0)
    base.update(overrides)
    cfg = Config(**base)
    cfg.validate()
    return cfg


class DrainCommandTests(unittest.TestCase):
    def test_drain_sets_stop_and_honours_the_deadline(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                await harness.send(Message.DRAIN, {"deadline_ms": 5000, "reason": "shutdown"})
                self.assertTrue(harness.runtime._stop.is_set())
                self.assertEqual(harness.runtime._stop_reason, "shutdown")
                remaining = harness.runtime._drain_deadline - time.monotonic()
                self.assertAlmostEqual(remaining, 5.0, delta=0.5)
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_shutdown_now_abandons_work(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                await harness.send(Message.SHUTDOWN_NOW, {})
                self.assertTrue(harness.runtime._stop.is_set())
                self.assertLessEqual(
                    harness.runtime._drain_deadline - time.monotonic(), 0.2
                )
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_unknown_frame_is_ignored(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                await harness.send(Message.STATS, {"inflight": 3})
                self.assertFalse(harness.runtime._stop.is_set())
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_malformed_frame_treats_master_as_gone(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                harness.ctl_master.sock.send(b"\x00garbage")
                await asyncio.sleep(0.05)
                self.assertTrue(harness.runtime._master_lost)
                self.assertTrue(harness.runtime._stop.is_set())
            finally:
                await harness.close()

        asyncio.run(scenario())


class MasterDeathTests(unittest.TestCase):
    def test_channel_eof_means_master_is_gone(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            harness.ctl_master.close()  # master died, kernel closes the socket
            await asyncio.sleep(0.1)
            self.assertTrue(harness.runtime._master_lost)
            self.assertTrue(harness.runtime._stop.is_set())
            self.assertEqual(harness.runtime._stop_reason, "master_lost")
            await harness.close()

        asyncio.run(scenario())


class HeartbeatTests(unittest.TestCase):
    def _drain_frames(self, harness: Harness):
        frames, _ = harness.hb_master.recv()
        return frames

    def test_first_heartbeat_reports_booting(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                harness.runtime._send_heartbeat()
                frames = self._drain_frames(harness)
                self.assertEqual(len(frames), 1)
                self.assertEqual(frames[0].kind, Message.HEARTBEAT)
                from keel.supervisor.control import decode_heartbeat

                hb = decode_heartbeat(frames[0])
                self.assertEqual(hb.seq, 0)
                self.assertEqual(hb.state, int(HeartbeatState.BOOTING))
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_sequence_increments(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                from keel.supervisor.control import decode_heartbeat

                harness.runtime._send_heartbeat()
                harness.runtime._send_heartbeat()
                frames = self._drain_frames(harness)
                seqs = [decode_heartbeat(f).seq for f in frames]
                self.assertEqual(seqs, [0, 1])
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_draining_state_is_reported(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                from keel.supervisor.control import decode_heartbeat

                harness.runtime._state = HeartbeatState.DRAINING
                harness.runtime._send_heartbeat()
                frames = self._drain_frames(harness)
                self.assertEqual(
                    decode_heartbeat(frames[0]).state, int(HeartbeatState.DRAINING)
                )
            finally:
                await harness.close()

        asyncio.run(scenario())


class SpecTests(unittest.TestCase):
    def test_config_roundtrip_through_the_spec(self):
        cfg = config(workers=4, port=1234, graceful_timeout=7.5)
        spec = WorkerSpec(1, 1, cfg.to_dict(), None, "app:app", 1)
        restored = config_from_spec(spec)
        self.assertEqual(restored.workers, 4)
        self.assertEqual(restored.port, 1234)
        self.assertEqual(restored.graceful_timeout, 7.5)

    def test_config_path_is_restored(self):
        cfg = config()
        spec = WorkerSpec(1, 1, cfg.to_dict(), "/tmp/keel.toml", "app:app", 1)
        restored = config_from_spec(spec)
        self.assertEqual(str(restored.config_path).replace("\\", "/"), "/tmp/keel.toml")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
