"""Run the miner of one checkout under the simulated clock and answer the harness's questions."""

from __future__ import annotations

import asyncio
import gc
import json
import os
import runpy
import socket
import ssl
import sys
import threading
import time
from collections import Counter
from pathlib import Path


def memory() -> dict[str, float]:
    """Current and peak resident memory in MiB."""
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    return {"rss_mib": int(status["VmRSS"].split()[0]) / 1024, "peak_rss_mib": int(status["VmHWM"].split()[0]) / 1024}


def main() -> None:
    options = json.loads(sys.argv[1])
    root = options["root"]
    os.chdir(root)
    sys.path[0] = root
    here = str(Path(__file__).resolve().parent)
    sys.path.append(here)
    from clock import SimClock

    counts = SimClock(options["start"], options["speed"]).install()
    sys.path.remove(here)
    totals: Counter = Counter()

    def audit(event: str, args: tuple) -> None:
        if event == "socket.connect" and isinstance(args[1], tuple) and args[1][0] not in ("127.0.0.1", "::1"):
            raise RuntimeError("benchmark: a connection outside this machine was blocked")

    sys.addaudithook(audit)
    load_paths = ssl.SSLContext.set_default_verify_paths

    def counted_load(self):
        totals["ca_bundle_loads"] += 1
        return load_paths(self)

    ssl.SSLContext.set_default_verify_paths = counted_load
    state: dict = {}
    link = socket.create_connection(("127.0.0.1", options["control_port"]))
    lock = threading.Lock()

    def send(**message) -> None:
        with lock:
            link.sendall((json.dumps(message) + "\n").encode())

    def objects() -> None:
        gc.collect()
        live = Counter(type(item).__name__ for item in gc.get_objects())
        send(reply="objects", total=sum(live.values()), tasks=len(asyncio.all_tasks()),
             **{name: live[name] for name in ("Channel", "DropsCampaign", "TimedDrop")})

    def control() -> None:
        for line in link.makefile("r", encoding="utf-8"):
            command = line.strip()
            if command == "sample":
                send(reply="sample", cpu_s=time.process_time(), wakeups=counts["wakeups"],
                     sleeps=counts["sleeps"], ca_bundle_loads=totals["ca_bundle_loads"], **memory())
            elif command == "profile":
                state["loop"].call_soon_threadsafe(start_profile)
            elif command == "objects":
                state["loop"].call_soon_threadsafe(objects)
            elif command == "quit":
                state["loop"].call_soon_threadsafe(finish)

    def start_profile() -> None:
        if options["profile"] == "cpu":
            import cProfile

            state["profile"] = cProfile.Profile()
            state["profile"].enable()
        send(reply="profile")

    def finish() -> None:
        if "profile" in state:
            state["profile"].disable()
            state["profile"].dump_stats(options["profile_out"])
        elif options["profile"] == "memory":
            import tracemalloc

            gc.collect()
            tracemalloc.take_snapshot().dump(options["profile_out"])
            tracemalloc.stop()
        send(reply="quit")
        state["client"].close()

    def patch_miner() -> None:
        import uvicorn

        from src.core.client import Twitch

        config = uvicorn.Config.__init__

        def local_config(self, app, *args, **kwargs):
            kwargs.update(host="127.0.0.1", port=options["web_port"])
            config(self, app, *args, **kwargs)

        uvicorn.Config.__init__ = local_config
        twitch_init, change_state, watch = Twitch.__init__, Twitch.change_state, Twitch.watch

        def captured_init(self, *args, **kwargs):
            twitch_init(self, *args, **kwargs)
            state.update(client=self, loop=asyncio.get_running_loop())
            threading.Thread(target=control, daemon=True).start()

        def reported_state(self, new_state):
            before = self._state.name
            change_state(self, new_state)
            if before == "CHANNELS_FETCH" and new_state.name == "CHANNEL_SWITCH":
                send(event="loaded", campaigns=len(self.inventory), channels=len(self.channels),
                     topics=sum(len(ws.topics) for ws in self.websocket.websockets))

        def reported_watch(self, channel, **kwargs):
            watch(self, channel, **kwargs)
            send(event="watching")

        Twitch.__init__, Twitch.change_state, Twitch.watch = captured_init, reported_state, reported_watch

    # The miner has imported everything by then. Importing it here would load aiohttp too early.
    run = asyncio.run

    def patch_then_run(main, **kwargs):
        patch_miner()
        return run(main, **kwargs)

    asyncio.run = patch_then_run
    if options["profile"] == "memory":
        import tracemalloc

        tracemalloc.start(12)
    sys.argv = ["main.py"]
    runpy.run_module("src", run_name="__main__")


if __name__ == "__main__":
    main()
