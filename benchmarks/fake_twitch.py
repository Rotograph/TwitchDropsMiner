"""A local stand-in for Twitch: TLS web server, HTTP CONNECT proxy, PubSub, chat, and drops that progress.

The miner talks to it through its own proxy setting, so it runs its normal TLS and proxy code. Replies
follow the fields the miner reads; names, IDs and amounts are made up.
"""

from __future__ import annotations

import asyncio
import base64
import json
import ssl
import subprocess
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from random import Random
from time import perf_counter

from aiohttp import WSMsgType, web
from clock import SimClock


HOSTS = ("*.twitch.tv", "*.chat.twitch.tv", "*.ttvnw.net", "*.hls.ttvnw.net", "api.github.com")
WINDOW = {"startAt": "2026-01-01T00:00:00Z", "endAt": "2099-01-01T00:00:00Z"}
REQUIRED_MINUTES = 15
VIEWCOUNT_SECONDS = 30  # per live channel
CHAT_HOST = "tmi.twitch.tv"
CHAT_SECONDS = 1
PADDING = "x" * 600  # signed media URLs are long


@dataclass(frozen=True)
class Load:
    """How much there is to mine and which options are on."""

    games: int
    campaigns: int
    channels_per_game: int
    idle_channels: int = 0
    viewer: bool = False  # an open dashboard

    def settings(self) -> dict:
        settings: dict = {"games_to_watch": [f"Game {n}" for n in range(self.games)]}
        if self.idle_channels:
            settings |= {
                "idle_channels": [f"idler{n}" for n in range(self.idle_channels)], "watch_slots": 2,
                "join_chat": True, "claim_channel_points": True, "claim_moments": True,
                "share_watch_streaks": True, "prefer_followed_channels": True,
            }
        return settings


LOADS = {
    # The channel limit of the miner with default options.
    "drops": Load(games=20, campaigns=200, channels_per_game=10),
    # A small Mining list with every channel points option except bets and raids.
    "points": Load(games=3, campaigns=20, channels_per_game=20, idle_channels=20),
    "dashboard": Load(games=3, campaigns=20, channels_per_game=20, idle_channels=20, viewer=True),
}


def make_certificate(folder: Path) -> tuple[Path, Path]:
    """Return (server chain with key, CA file) made with the openssl command.

    The CA file also holds the system's certificates: their number decides what loading the file costs.
    """
    def openssl(*args: str) -> None:
        subprocess.run(["openssl", *args], cwd=folder, check=True, capture_output=True)

    (folder / "san.cnf").write_text(
        "basicConstraints=CA:FALSE\nauthorityKeyIdentifier=keyid\nsubjectAltName=" + ",".join(f"DNS:{host}" for host in HOSTS), encoding="ascii")
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.pem",
            "-days", "3650", "-subj", "/CN=Benchmark CA", "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf.key", "-out", "leaf.csr", "-subj", "/CN=benchmark")
    openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
            "-days", "3650", "-extfile", "san.cnf", "-out", "leaf.pem")
    (folder / "server.pem").write_bytes((folder / "leaf.pem").read_bytes() + (folder / "leaf.key").read_bytes())
    system = ssl.get_default_verify_paths().cafile
    bundle = folder / "bundle.pem"
    bundle.write_bytes((Path(system).read_bytes() if system else b"") + (folder / "ca.pem").read_bytes())
    return folder / "server.pem", bundle


class FakeTwitch:
    def __init__(self, load: Load, client_id: str, clock: SimClock):
        self.load, self.client_id, self.clock = load, client_id, clock
        self.http: Counter = Counter()
        self.gql: Counter = Counter()
        self.connections: Counter = Counter()
        self.pubsub: Counter = Counter()
        self.unexpected: Counter = Counter()
        self.sockets: dict[web.WebSocketResponse, set[str]] = {}
        self.minutes: Counter = Counter()
        self.counting: set[asyncio.Task] = set()
        self.claimed: set[str] = set()
        self.completed: dict[str, tuple[float, float]] = {}
        # Seconds from the last minute of a drop to its claim: real for announced drops, else simulated.
        self.latency: dict[str, list[float]] = {"announced_real_s": [], "silent_sim_s": []}
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ data

    @staticmethod
    def game(number: int) -> dict:
        return {"id": str(1000 + number), "name": f"Game {number}", "displayName": f"Game {number}",
                "slug": f"game-{number}", "boxArtURL": "https://static-cdn.jtvnw.net/ttv-boxart/x-{width}x{height}.jpg"}

    def user(self, login: str) -> dict:
        """The channel behind a login: streamer<n> plays a listed game, idler<n> plays another one."""
        idle = login.startswith("idler")
        number = int(login.removeprefix("idler" if idle else "streamer"))
        live = not idle or number % 4 != 3
        return {
            "id": str((90000 if idle else 10000) + number), "login": login, "displayName": login.title(),
            "stream": {"id": str((95000 if idle else 50000) + number), "viewersCount": number * 37 % 1000 + 1}
            if live else None,
            "broadcastSettings": {"game": self.game(999 if idle else number // self.load.channels_per_game),
                                  "title": f"Stream {number}"},
        }

    def campaign(self, number: int, *, progress: bool = False) -> dict:
        drops = []
        for index in range(4):
            key = f"{number}-{index}"
            drop = {
                "id": f"drop-{key}", "name": f"Drop {index}", **WINDOW, "requiredMinutesWatched": REQUIRED_MINUTES,
                "requiredSubs": 0, "preconditionDrops": [{"id": f"drop-{number}-{index - 1}"}] if index else [],
                "benefitEdges": [{"entitlementLimit": 1, "benefit": {
                    "id": f"benefit-{key}", "name": f"Reward {index}", "distributionType":
                    ("DIRECT_ENTITLEMENT", "BADGE", "EMOTE")[(number + index) % 3], "createdAt": WINDOW["startAt"],
                    "imageAssetURL": f"https://static-cdn.jtvnw.net/reward-{key}.png"}}],
            }
            if progress:
                done = self.minutes[drop["id"]] >= REQUIRED_MINUTES
                drop["self"] = {"currentMinutesWatched": self.minutes[drop["id"]], "currentSubs": 0,
                                "hasPreconditionsMet": True, "isClaimed": drop["id"] in self.claimed,
                                "dropInstanceID": f"1#campaign-{number}#{drop['id']}" if done else None}
            drops.append(drop)
        return {"id": f"campaign-{number}", "name": f"Campaign {number}", "status": "ACTIVE", **WINDOW,
                "self": {"isAccountConnected": True}, "game": self.game(number % self.load.games),
                "description": "Watch to earn rewards. " * 20, "owner": {"id": "1", "name": "Owner"},
                "detailsURL": "https://www.twitch.tv/details", "accountLinkURL": "https://www.twitch.tv/link",
                "allow": {"channels": [], "isEnabled": True}, "timeBasedDrops": drops}

    def current_drop(self, channel_id: int) -> str | None:
        if channel_id >= 90000:
            return None
        game = (channel_id - 10000) // self.load.channels_per_game
        ids = (f"drop-{number}-{index}" for number in range(game, self.load.campaigns, self.load.games)
               for index in range(4))
        return next((drop for drop in ids if drop not in self.claimed), None)

    # --------------------------------------------------------------- GraphQL

    def answer(self, operation: dict) -> dict:
        name = operation.get("operationName")
        if name is None:
            name = operation["query"].split("query ", 1)[1].split("(")[0].split("{")[0].strip()
        variables = operation.get("variables", {})
        self.gql[name] += 1
        handler = getattr(self, f"gql_{name}", None)
        if handler is None:
            self.unexpected[f"gql {name}"] += 1
            return {"data": {}}
        return {"data": handler(variables)}

    @staticmethod
    def me(**fields) -> dict:
        return {"currentUser": {"id": "1", "login": "bench", "displayName": "bench", **fields}}

    def gql_CurrentUser(self, _: dict) -> dict:
        return self.me(profileImageURL="https://static-cdn.jtvnw.net/avatar.png")

    def gql_ChatPresenceLogin(self, _: dict) -> dict:
        return self.me()

    def gql_Inventory(self, _: dict) -> dict:
        started = sorted({int(drop.split("-")[1]) for drop in self.minutes})
        awards = [{"id": f"old-benefit-{n}", "lastAwardedAt": WINDOW["startAt"], "name": f"Old reward {n}",
                   "totalCount": 1} for n in range(300)]
        awards += [{"id": drop.replace("drop", "benefit"), "lastAwardedAt": "2026-12-01T00:00:00Z"}
                   for drop in sorted(self.claimed)]
        return self.me(inventory={"gameEventDrops": awards, "dropCampaignsInProgress": [
            self.campaign(number, progress=True) for number in started]})

    def gql_ViewerDropsDashboard(self, _: dict) -> dict:
        return self.me(dropCampaigns=[
            {key: value for key, value in self.campaign(n).items() if key not in ("timeBasedDrops", "allow")}
            for n in range(self.load.campaigns)])

    def gql_DropCampaignDetails(self, variables: dict) -> dict:
        return {"user": {"id": "1", "dropCampaign": self.campaign(int(variables["dropID"].split("-")[1]))}}

    def gql_DirectoryPage_Game(self, variables: dict) -> dict:
        game, count = int(variables["slug"].split("-")[1]), self.load.channels_per_game
        users = [self.user(f"streamer{n}") for n in range(game * count, (game + 1) * count)]
        return {"game": {"id": str(1000 + game), "streams": {"edges": [{"node": {
            **user["stream"], "game": self.game(game), "title": user["broadcastSettings"]["title"],
            "broadcaster": {key: user[key] for key in ("id", "login", "displayName")}}} for user in users]}}}

    def gql_VideoPlayerStreamInfoOverlayChannel(self, variables: dict) -> dict:
        return {"user": self.user(variables["channel"])}

    def gql_ChannelBanStatus(self, variables: dict) -> dict:
        return {"user": {"id": variables["channelID"], "self": {"banStatus": None}}}

    def gql_FollowedLiveChannels(self, _: dict) -> dict:
        return self.me(followedLiveUsers={"edges": []})

    def gql_DropsHighlightService_AvailableDrops(self, variables: dict) -> dict:
        channel = int(variables["channelID"])
        game = (channel - 10000) // self.load.channels_per_game
        return {"channel": {"id": str(channel), "viewerDropCampaigns": None if channel >= 90000 else [
            {"id": f"campaign-{n}"} for n in range(game, self.load.campaigns, self.load.games)]}}

    def gql_DropCurrentSessionContext(self, variables: dict) -> dict:
        drop = self.current_drop(int(variables["channelID"]))
        return self.me(dropCurrentSession=drop and {
            "dropID": drop, "currentMinutesWatched": self.minutes[drop], "requiredMinutesWatched": REQUIRED_MINUTES})

    def gql_DropsPage_ClaimDropRewards(self, variables: dict) -> dict:
        drop = variables["input"]["dropInstanceID"].split("#")[2]
        if drop in self.claimed:
            return {"claimDropRewards": {"status": "DROP_INSTANCE_ALREADY_CLAIMED"}}
        self.claimed.add(drop)
        simulated, real = self.completed[drop]
        if self.announced(drop):
            self.latency["announced_real_s"].append(perf_counter() - real)
        else:
            self.latency["silent_sim_s"].append(self.clock.time() - simulated)
        return {"claimDropRewards": {"status": "ELIGIBLE_FOR_ALL"}}

    def gql_PlaybackAccessToken(self, _: dict) -> dict:
        return {"streamPlaybackAccessToken": {"value": json.dumps({"padding": PADDING}), "signature": "s" * 40}}

    def gql_ChannelPointsContext(self, variables: dict) -> dict:
        user = self.user(variables["channelLogin"])
        return {"community": {"id": user["id"], "channel": {"id": user["id"], "self": {"communityPoints": {
            "balance": 1000, "availableClaim": None, "activeMultipliers": []}}}}}

    def gql_ViewerMilestones(self, variables: dict) -> dict:
        return {"user": {"channel": {"id": self.user(variables["login"])["id"], "self": {"viewerMilestones": []}}}}

    def gql_RewardCampaigns(self, _: dict) -> dict:
        return {"rewardCampaignsAvailableToUser": []}

    gql_RewardCampaignArtwork = gql_RewardCampaigns

    def gql_RewardCampaignProgress(self, _: dict) -> dict:
        return self.me(inventory={"viewerRewardDropCampaignsInProgress": [], "completedRewardCampaigns": []})

    gql_RewardCampaignHints = gql_CompletedRewardCampaigns = gql_RewardCampaignProgress

    # ------------------------------------------------------------------ HTTP

    async def handle(self, request: web.Request) -> web.StreamResponse:
        host = request.host.split(":")[0]
        if host == "pubsub-edge.twitch.tv":
            return await self.handle_pubsub(request)
        if host == "irc-ws.chat.twitch.tv":
            return await self.handle_chat(request)
        body = await request.read()
        self.http[f"{request.method} {host}"] += 1
        if host == "gql.twitch.tv":
            query = json.loads(body)
            return web.json_response([self.answer(op) for op in query] if isinstance(query, list) else self.answer(query))
        if host == "id.twitch.tv":
            return web.json_response({"client_id": self.client_id, "user_id": "1", "login": "bench"})
        if host == "usher.ttvnw.net":
            login = request.path.rsplit("/", 1)[1].removesuffix(".m3u8")
            return web.Response(text="#EXTM3U\n" + "".join(
                f"#EXT-X-STREAM-INF:BANDWIDTH={n}\nhttps://playlist.hls.ttvnw.net/{n}/{login}/{PADDING}.m3u8\n"
                for n in range(5, 0, -1)))
        if host == "playlist.hls.ttvnw.net":
            last, login = int(self.clock.time() // 2), request.path.split("/")[2]
            return web.Response(text="#EXTM3U\n#EXT-X-VERSION:3\n" + "".join(
                f"#EXT-X-PROGRAM-DATE-TIME:2026-12-31T00:00:00Z\n#EXTINF:2.000,live\n"
                f"https://edge.hls.ttvnw.net/{login}/{n}/{PADDING}.ts\n" for n in range(last - 14, last + 1)))
        if host == "edge.hls.ttvnw.net":
            return web.Response()
        if host == "www.twitch.tv":
            return web.Response(text='<script>{"beacon_url": "https://spade.twitch.tv/track"}</script>',
                                content_type="text/html")
        if host == "spade.twitch.tv":
            data = (await request.post())["data"]
            channel = int(json.loads(base64.b64decode(data))[0]["properties"]["channel_id"])
            self.counting.add(task := asyncio.create_task(self.minute_watched(channel)))
            task.add_done_callback(self.counting.discard)
            return web.Response(status=204)
        if host == "api.github.com":
            return web.json_response({"tag_name": "v0.0.1", "html_url": "https://github.com/x"})
        self.unexpected[f"{request.method} {host}"] += 1
        return web.Response(status=404)

    @staticmethod
    def announced(drop: str) -> bool:
        """Every second drop completes without a PubSub message, so the miner has to find it."""
        return int(drop.rsplit("-", 1)[1]) % 2 == 0

    async def minute_watched(self, channel_id: int) -> None:
        drop = self.current_drop(channel_id)
        if drop is None or drop in self.completed:
            return
        # Twitch counts a minute some time after the watch event. A fixed delay would tie each claim to the miner's own
        # one-minute rhythm, and small shifts of that rhythm would then look like a faster or slower claim.
        await asyncio.sleep(Random(drop).uniform(0, 60) / self.clock.speed)
        if drop in self.completed:
            return
        self.minutes[drop] += 1
        done = self.minutes[drop] >= REQUIRED_MINUTES
        if done:
            self.completed[drop] = self.clock.time(), perf_counter()
        if self.announced(drop):
            campaign = drop.split("-")[1]
            data = {"drop_id": drop, "channel_id": str(channel_id)}
            await self.publish("user-drop-events.1", {"type": "drop-progress", "data": {
                **data, "current_progress_min": self.minutes[drop], "required_progress_min": REQUIRED_MINUTES}})
            if done:
                await self.publish("user-drop-events.1", {"type": "drop-claim", "data": {
                    **data, "drop_instance_id": f"1#campaign-{campaign}#{drop}"}})

    # ------------------------------------------------------------ websockets

    async def publish(self, topic: str, message: dict) -> None:
        for ws, topics in list(self.sockets.items()):
            if topic in topics and not ws.closed:
                self.pubsub["received MESSAGE"] += 1
                await ws.send_json({"type": "MESSAGE", "data": {"topic": topic, "message": json.dumps(message)}})

    async def handle_pubsub(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        topics = self.sockets[ws] = set()
        try:
            async for message in ws:
                data = json.loads(message.data)
                self.pubsub[f"sent {data['type']}"] += 1
                if data["type"] == "PING":
                    await ws.send_json({"type": "PONG"})
                    continue
                change = topics.update if data["type"] == "LISTEN" else topics.difference_update
                change(data["data"]["topics"])
                await ws.send_json({"type": "RESPONSE", "error": "", "nonce": data.get("nonce")})
        finally:
            del self.sockets[ws]
        return ws

    async def handle_chat(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        chatter = None
        try:
            async for message in ws:
                if message.type is WSMsgType.TEXT and message.data.startswith("JOIN "):
                    room = message.data[5:].strip()
                    await ws.send_str(f":bench!bench@bench.{CHAT_HOST} JOIN {room}\r\n")
                    chatter = asyncio.create_task(self.chat(ws, room))
        finally:
            if chatter is not None:
                chatter.cancel()
        return ws

    async def chat(self, ws: web.WebSocketResponse, room: str) -> None:
        while not ws.closed:
            await asyncio.sleep(CHAT_SECONDS / self.clock.speed)
            self.pubsub["received chat"] += 1
            await ws.send_str(f":viewer!viewer@viewer.{CHAT_HOST} PRIVMSG {room} :an ordinary chat message\r\n")

    async def send_channel_events(self) -> None:
        """Viewer counts for each live channel, and one title change per hour for every fifth channel."""
        due: dict[str, float] = {}
        while True:
            await asyncio.sleep(0.02)
            now = self.clock.time()
            for topic in [topic for topics in self.sockets.values() for topic in topics]:
                kind, _, channel = topic.partition(".")
                period = VIEWCOUNT_SECONDS if kind == "video-playback-by-id" else 3600
                if kind not in ("video-playback-by-id", "broadcast-settings-update") or (
                        period == 3600 and int(channel) % 5):
                    continue
                # Spread the channels over the period, as on Twitch.
                if topic not in due:
                    due[topic] = now + period * (int(channel) * 7919 % 1000) / 1000
                if now < due[topic]:
                    continue
                due[topic] += period
                await self.publish(topic, {"type": "viewcount", "server_time": now, "viewers": int(now) % 997 + 1}
                                   if period != 3600 else {
                    "channel_id": channel, "type": "broadcast_settings_update", "channel": "x", "old_status": "a",
                    "status": "b", "old_game": "g", "game": "g", "old_game_id": 1, "game_id": 1})

    # ---------------------------------------------------------------- server

    async def start(self, certificate: Path) -> int:
        """Start the TLS server and the proxy in front of it; returns the proxy port."""
        app = web.Application(client_max_size=2**24)
        app.router.add_route("*", "/{tail:.*}", self.handle)
        self._runner = web.AppRunner(app, access_log=None, shutdown_timeout=1)
        await self._runner.setup()
        context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        context.load_cert_chain(certificate)
        site = web.TCPSite(self._runner, "127.0.0.1", 0, ssl_context=context)
        await site.start()
        self._port = site._server.sockets[0].getsockname()[1]
        self._proxy = await asyncio.start_server(self._tunnel, "127.0.0.1", 0)
        self._spawn(self.send_channel_events())
        return self._proxy.sockets[0].getsockname()[1]

    def _spawn(self, work) -> None:
        task = asyncio.create_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _tunnel(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            self.connections[head.split()[1].split(":")[0]] += 1
            up_reader, up_writer = await asyncio.open_connection("127.0.0.1", self._port)
            writer.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
            self._spawn(self._pipe(up_reader, writer))
            await self._pipe(reader, up_writer)
        except (OSError, asyncio.IncompleteReadError):
            writer.close()

    @staticmethod
    async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()

    async def stop(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        self._proxy.close()
        await self._runner.cleanup()

    def snapshot(self) -> dict[str, Counter]:
        return {name: Counter(getattr(self, name)) for name in ("http", "gql", "connections", "pubsub")}
