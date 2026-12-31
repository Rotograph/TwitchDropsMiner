# Progress of the 10x hunt

Phase: 2 done, final review. Read this file and `git log perf/10x-hunt` first after a restart.

## Bottlenecks

| # | Bottleneck | Load | Before | After | Status |
|---|---|---|---|---|---|
| 1 | CA certificates read again for every connection | points | 27.3 CPU s/h | 11.0 | fixed, cc87f46a |
| 2 | New connection after every segment check | points | 11.0 CPU s/h | 6.0 | fixed, 74c18437 |
| 3 | `Connection: close` on playlist polls | points | 6.0 CPU s/h | 5.1 | fixed, d3a7cc2f |
| 4 | One request per game directory | drops | 283 GQL requests/h, 9.5 s startup | 189, 5.4 s | fixed, 6529415f |
| 5 | One request per channel for available drops | points | 403 GQL requests/h | 306 | fixed, 17bc3231 |
| 6 | Selection reads the clock for every campaign | drops | 6.4 CPU s/h | 5.5 | fixed, 2b5ffbde |

Each row compares a commit with the one before it: median of 5 simulated hours.

## Final numbers

Median of 4 runs of 6 simulated hours against the fake Twitch, base 381c72f1 and code b18b2578.
The last code fix, 0ecc17df, changes only the time limits after a failed batch and is not in this run.

| Metric | Load | Before | After | Factor |
|---|---|---|---|---|
| CPU s per hour | points | 30.3 | 6.3 | 4.8x |
| CPU s per hour | drops | 19.8 | 7.0 | 2.8x |
| CPU s per hour | dashboard open | 31.1 | 7.3 | 4.3x |
| Peak memory, MiB | drops | 99.8 | 100.6 | 0.99x |
| Peak memory, MiB | points | 96.4 | 98.5 | 0.98x |
| Peak memory, MiB | dashboard open | 95.4 | 98.1 | 0.97x |
| HTTP requests per hour | drops | 2,581 | 2,469 | 1.05x |
| HTTP requests per hour | points | 5,091 | 4,963 | 1.03x |
| GQL requests per hour | drops | 316 | 187 | 1.7x |
| GQL requests per hour | points | 430 | 298 | 1.4x |
| Start until watching, s | drops | 9.5 | 5.5 | 1.7x |
| Start until watching, s | points | 2.48 | 2.41 | 1.03x |
| Claim after Twitch announces it, ms | points | 27 | 21 | 1.3x |
| New connections per hour (extra) | points | 4,777 | 233 | 20x |

A claim that Twitch does not announce has no proven difference. One run gave a mean about 15% slower,
the repeat with independent minute timing one 31% faster. Runs share the same drops and delays,
so their spread is understated, and the number of checks per hour did not change.

No metric is more than 5% worse. None of the five requested metrics reached 10x.

## Rejected

| Idea | Measured | Reason |
|---|---|---|
| Look only at campaigns of the channel's game during selection | 3% less CPU (drops), none (points) | under 10% |
| Faster loop in the diagnostics recorder | no gain | under 10%; without the recorder CPU falls 14%, but the diagnostics file needs it |
| No channel updates while no dashboard is open | 4% less CPU (drops), none (points) | under 10% |
| Skip the `pydantic.v1` import | 3% less memory | under 10%; libraries take 63 of the 72 MiB after import |
| Fewer segment checks | not tried | they are what counts as watching |
| Sanitize diagnostics later | not tried | it would keep raw Twitch answers in memory |

The first three were attempts 7, 8 and 9, in a row: the stop condition "three attempts under 10%" is met.

## Decisions

- Base branch: `feat/idle-watch-points`, which already holds the earlier startup, memory and cleanup work (#291, #293).
- The repository has no tkinter. Area C covered the web dashboard and the event loop.
- On Linux, OpenSSL reads the CA file once at start. A CA file that changes while the miner runs is used after a restart.
- Flagless directory lookups keep one request per game: there are few, and each has its own 5 second limit.
- A batch that fails is asked again one by one, so one bad game or channel does not hide the others. That costs 21 requests instead of 20 in that case, and 1 instead of 20 in every other case.
- A batch gets a time limit, because the GQL client retries a service timeout without end: 10 s for directories; 5 s for drops reads, then up to 10 s for each channel asked again. The worst case for a drops read is 15 s instead of 10 s.
- The number of segment checks stays the same.
