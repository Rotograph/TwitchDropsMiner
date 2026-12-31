# Benchmarks

`bench.py` runs the real miner against a fake Twitch on the same machine. It needs no account, and the miner's connections to other machines are refused while it runs.

```sh
python benchmarks/bench.py before.json
python benchmarks/bench.py after.json --checkout ../other-worktree
python benchmarks/bench.py profile.json --runs 1 --profile cpu     # or memory
```

It needs Linux, the miner's packages (`pip install .`) and the `openssl` command. Linux because the TLS code the miner uses differs per system, and the Docker image is Linux. A full run takes about 15 minutes.

## How it works

- `fake_twitch.py` answers GQL, playlists, media segments, watch events, PubSub and chat over TLS, behind a local proxy. The miner reaches it through its own `proxy` setting.
- `child.py` starts `src` and answers the benchmark's questions about CPU time, memory and loaded objects.
- `clock.py` speeds up time. At the default `--speed 30`, one simulated hour takes two minutes, with the same number of polls, refreshes and messages as a real hour.

The answers are written by hand from the fields the miner reads. They are not recordings.

## Loads

| Name | Content |
|---|---|
| `drops` | 20 games, 200 campaigns, 10 channels per game |
| `points` | 3 games, 20 campaigns, 20 idle channels, two watch slots, chat and channel points |
| `dashboard` | `points` with one open dashboard |

## Figures

Each figure is printed as median, minimum and maximum: five startups and `--runs` simulated hours per load.

- `cpu_s_per_hour`: process CPU time in one simulated hour.
- `peak_rss_mib`, `rss_mib`: resident memory from `/proc`.
- `http_requests_per_hour`, `gql_requests_per_hour`, `new_connections_per_hour`: counted by the fake Twitch.
- `startup_listening_s`, `startup_watching_s`: real time from process start until the dashboard listens and the first channel is watched.
- `cpu_s_per_reload`: CPU time of one full inventory reload.
- `claim_latency_announced_real_s`: real time between a PubSub drop message and its claim.
- `claim_latency_silent_sim_s`: simulated time until the miner claims a drop that Twitch never announced.

Compare runs from the same machine only. Local latency is almost zero, so startup and claim times show the miner's own share, not what a user on a real network sees.
