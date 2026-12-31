"""Benchmark the whole miner against a local fake Twitch. See README.md."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

import aiohttp
from clock import SimClock
from fake_twitch import LOADS, FakeTwitch, make_certificate
from yarl import URL


HERE = Path(__file__).resolve().parent
RELOADS = 5
STARTS = 5


class Miner:
    """One miner process in its own folder, with its fake Twitch and a control connection."""

    def __init__(self, checkout: Path, folder: Path, load: str, certificates: tuple[Path, Path], client_id: str,
                 speed: float, profile: str = "", profile_out: Path | None = None):
        self.checkout, self.folder, self.load = checkout, folder, LOADS[load]
        self.certificate, self.ca = certificates
        self.clock = SimClock(time.time(), speed)
        self.fake = FakeTwitch(self.load, client_id, self.clock)
        self.profile, self.profile_out = profile, profile_out
        self.messages: asyncio.Queue = asyncio.Queue()
        self.marks: dict[str, float] = {}
        self.lines: list[str] = []

    async def __aenter__(self) -> Miner:
        proxy = await self.fake.start(self.certificate)
        for name in ("src", "lang", "web", "icons"):
            shutil.copytree(self.checkout / name, self.folder / name, ignore=shutil.ignore_patterns("__pycache__"))
        data = self.folder / "data"
        data.mkdir()
        (data / "settings.json").write_text(
            json.dumps({**self.load.settings(), "proxy": f"http://127.0.0.1:{proxy}"}), encoding="utf-8")
        jar = aiohttp.CookieJar()
        jar.update_cookies({"auth-token": "bench"}, URL("https://www.twitch.tv"))
        jar.save(data / "cookies.jar")
        self._control = await asyncio.start_server(self._link, "127.0.0.1", 0)
        # Compiled first, as in the Docker image.
        await asyncio.to_thread(subprocess.run, [sys.executable, "-m", "compileall", "-q", str(self.folder / "src")],
                                check=True)
        probe = await asyncio.start_server(lambda *_: None, "127.0.0.1", 0)
        self.web_port = probe.sockets[0].getsockname()[1]
        probe.close()
        options = {"root": str(self.folder), "start": self.clock.start, "speed": self.clock.speed,
                   "web_port": self.web_port, "control_port": self._control.sockets[0].getsockname()[1],
                   "profile": self.profile, "profile_out": str(self.profile_out)}
        self.started = time.perf_counter()
        self.process = await asyncio.create_subprocess_exec(
            sys.executable, str(HERE / "child.py"), json.dumps(options), stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, env={**os.environ, "PYTHONUTF8": "1", "PYTHONUNBUFFERED": "1",
                                           "SSL_CERT_FILE": str(self.ca)})
        self._drain = asyncio.create_task(self._read_output())
        return self

    async def __aexit__(self, *error) -> None:
        if self.process.returncode is None:
            self.process.kill()
        await self.process.wait()
        await self._drain
        self._control.close()
        await self.fake.stop()
        if error[0] is not None:
            print("".join(self.lines[-90:]), file=sys.stderr)

    async def _read_output(self) -> None:
        while line := (await self.process.stdout.readline()).decode("utf-8", "replace"):
            self.lines.append(line)
            if "Uvicorn running" in line:
                self.mark("listening")

    def mark(self, name: str) -> None:
        self.marks.setdefault(name, time.perf_counter() - self.started)

    async def _link(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        try:
            while line := await reader.readline():
                message = json.loads(line)
                if "event" in message:
                    self.mark(message["event"])
                self.messages.put_nowait(message)
        except ConnectionError:
            pass  # a killed miner resets the link

    async def receive(self, key: str, value: str, timeout: float = 45) -> dict:
        async with asyncio.timeout(timeout):
            while True:
                if self.process.returncode is not None:
                    raise RuntimeError("the miner stopped early")
                try:
                    message = await asyncio.wait_for(self.messages.get(), 1)
                except TimeoutError:
                    continue
                if message.get(key) == value:
                    return message

    async def ask(self, command: str) -> dict:
        self._writer.write(f"{command}\n".encode())
        return await self.receive("reply", command)

    def problems(self) -> list[str]:
        return sorted({line.split("\t", 1)[-1].strip()[:160] for line in self.lines
                       if any(word in line for word in ("ERROR", "CRITICAL", "WARNING", "Traceback"))})


class Dashboard:
    """One open dashboard: a Socket.IO client that counts what it receives."""

    def __init__(self) -> None:
        self.events: Counter = Counter()
        self.bytes = 0

    async def run(self, port: int) -> None:
        async with aiohttp.ClientSession() as session, session.ws_connect(
            f"http://127.0.0.1:{port}/socket.io/?EIO=4&transport=websocket", max_msg_size=0,
        ) as ws:
            async for message in ws:
                if message.data.startswith("0"):
                    await ws.send_str("40")
                elif message.data == "2":
                    await ws.send_str("3")
                elif message.data.startswith("42"):
                    self.events[json.loads(message.data[2:])[0]] += 1
                    self.bytes += len(message.data)


def cpu(before: dict, after: dict) -> float:
    return after["cpu_s"] - before["cpu_s"]


async def simulated_hour(miner: Miner, hours: float) -> dict:
    """One hour of mining after the first load, then a few reloads on their own."""
    loaded = await miner.receive("event", "loaded")
    await miner.receive("event", "watching")
    dashboard = Dashboard()
    viewer = asyncio.create_task(dashboard.run(miner.web_port)) if miner.load.viewer else None
    if viewer is not None:
        await asyncio.sleep(1)
    if miner.profile == "cpu":
        await miner.ask("profile")
    events, size = Counter(dashboard.events), dashboard.bytes
    before, counted, began = await miner.ask("sample"), miner.fake.snapshot(), miner.clock.time()
    await asyncio.sleep(hours * 3600 / miner.clock.speed)
    after, seen, ended = await miner.ask("sample"), miner.fake.snapshot(), miner.clock.time()
    scale = 3600 / (ended - began)
    traffic = {name: {key: round(count * scale, 1) for key, count in sorted((seen[name] - counted[name]).items())}
               for name in seen}
    figures = {
        "cpu_s_per_hour": cpu(before, after) * scale,
        "peak_rss_mib": after["peak_rss_mib"], "rss_mib": after["rss_mib"],
        "http_requests_per_hour": sum(traffic["http"].values()),
        "gql_requests_per_hour": traffic["http"].get("POST gql.twitch.tv", 0),
        "gql_operations_per_hour": sum(traffic["gql"].values()),
        "new_connections_per_hour": sum(traffic["connections"].values()),
        "websocket_messages_sent_per_hour": sum(
            count for key, count in traffic["pubsub"].items() if key.startswith("sent")),
        "loop_sleeps_per_hour": (after["sleeps"] - before["sleeps"]) * scale,
    }
    if viewer is not None:
        if viewer.done():
            raise RuntimeError("the dashboard client disconnected")
        traffic["dashboard"] = {key: round(n * scale, 1) for key, n in (dashboard.events - events).items()}
        figures["dashboard_events_per_hour"] = sum(traffic["dashboard"].values())
        figures["dashboard_kib_per_hour"] = (dashboard.bytes - size) * scale / 1024
    result = {"figures": figures, "traffic": traffic,
              "loaded": {key: loaded[key] for key in ("campaigns", "channels", "topics")},
              "ca_bundle_loads_per_hour": (after["ca_bundle_loads"] - before["ca_bundle_loads"]) * scale, "latency": miner.fake.latency}
    if not miner.profile:
        costs = []
        async with aiohttp.ClientSession(headers={"X-TDM-Request": "1"}) as session:
            for _ in range(RELOADS):
                before = await miner.ask("sample")
                async with session.post(f"http://127.0.0.1:{miner.web_port}/api/reload") as response:
                    response.raise_for_status()
                await miner.receive("event", "loaded")
                await asyncio.sleep(0.5)
                costs.append(cpu(before, await miner.ask("sample")))
        figures["cpu_s_per_reload"] = statistics.median(costs)
        result["objects"] = await miner.ask("objects")
    else:
        await miner.ask("quit")
    if viewer is not None:
        viewer.cancel()
    result.update(problems=miner.problems(), unexpected=dict(miner.fake.unexpected))
    return result


async def startup(miner: Miner) -> dict:
    await miner.receive("event", "watching")
    sample = await miner.ask("sample")
    return {"startup_listening_s": miner.marks["listening"], "startup_watching_s": miner.marks["watching"],
            "startup_cpu_s": sample["cpu_s"]}


async def run(args: argparse.Namespace) -> dict:
    results: dict[str, list[dict]] = {}
    with tempfile.TemporaryDirectory(prefix="tdm-bench-", ignore_cleanup_errors=True) as directory:
        base = Path(directory)
        certificates = make_certificate(base)
        client_id = subprocess.run(
            [sys.executable, "-c", "from src.config import ClientType; print(ClientType.ANDROID_APP.CLIENT_ID)"],
            cwd=args.checkout, capture_output=True, text=True, check=True).stdout.strip()
        slots = asyncio.Semaphore(args.jobs)

        def miner(name: str, load: str, speed: float, **options) -> Miner:
            return Miner(args.checkout, base / name, load, certificates, client_id, speed, **options)

        async def hour(load: str, number: int) -> dict:
            async with slots:
                out = args.profile and args.out.with_name(f"{args.out.stem}-{load}-{number}.{args.profile}")
                async with miner(f"{load}{number}", load, args.speed, profile=args.profile, profile_out=out) as m:
                    return await simulated_hour(m, args.hours)

        for load in args.loads:
            starts = []
            if not args.profile:
                # One at a time: they measure wall time.
                for number in range(STARTS):
                    async with miner(f"{load}-start{number}", load, 1) as m:
                        starts.append(await startup(m))
            results[load] = [{"figures": figures} for figures in starts]
        hours = await asyncio.gather(*(hour(load, n) for n in range(args.runs) for load in args.loads))
        for index, result in enumerate(hours):
            results[args.loads[index % len(args.loads)]].append(result)
    return results


def summary(results: list[dict]) -> dict[str, tuple[float, float, float]]:
    """Median, minimum and maximum of each figure."""
    values: dict[str, list[float]] = {}
    for result in results:
        for name, value in result["figures"].items():
            values.setdefault(name, []).append(value)
        for name, latencies in result.get("latency", {}).items():
            values.setdefault(f"claim_latency_{name}", []).extend(latencies)
    return {name: (statistics.median(v), min(v), max(v)) for name, v in values.items() if v}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="JSON file for the results")
    parser.add_argument("--checkout", type=Path, default=HERE.parent, help="miner to measure (default: this one)")
    parser.add_argument("--loads", nargs="+", choices=LOADS, default=list(LOADS))
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--jobs", type=int, default=4, help="miners at the same time")
    parser.add_argument("--hours", type=float, default=1)
    parser.add_argument("--speed", type=float, default=30, help="simulated seconds per second")
    parser.add_argument("--profile", choices=("cpu", "memory"), default="",
                        help="write a cProfile or tracemalloc file per run instead of timing")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("run this on Linux: the miner's TLS code is different elsewhere")
    args.checkout, args.out = args.checkout.resolve(), args.out.resolve()
    results = asyncio.run(run(args))
    args.out.write_text(json.dumps(results, indent=1), encoding="utf-8")
    for load, rows in results.items():
        print(f"\n{load}: {'median':>38} {'min':>12} {'max':>12}")
        for name, (middle, low, high) in summary(rows).items():
            print(f"  {name:36} {middle:12.3f} {low:12.3f} {high:12.3f}")
        for key in ("problems", "unexpected"):
            if found := {str(item) for row in rows for item in row.get(key, ())}:
                print(f"  {key}: {sorted(found)[:8]}")


if __name__ == "__main__":
    main()
