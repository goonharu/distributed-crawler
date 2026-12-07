# Distributed Crawler

A distributed web crawler in Rust (async, on [tokio](https://tokio.rs)). Several crawler
processes (**nodes**) split the work of crawling a site, and coordinate only through one
shared **Redis**. A single command-line tool, `crawl`, starts nodes, submits crawl jobs and
reads their progress and results.

Given a base URL, a job crawls every page reachable from it under that base path and
reports its `WebStats`:

| Field | Meaning |
|---|---|
| `num_files` | unique URLs under the base path that we found a link to and that exist (2xx) |
| `num_exts` | number of distinct file extensions among those files |
| `ext_counts` | number of files for each extension |
| `total_word_count` | total words in all HTML pages, excluding tags, attributes and comments |

- [Quick start](#quick-start)
- [The CLI](#the-cli)
- [How it works](#how-it-works): how nodes coordinate, how progress is tracked, how the cluster knows a job is done
- [Rules and corner cases](#rules-and-corner-cases)
- [Testing and results](#testing-and-results)
- [Demo script](#demo-script)
- [Known limitations](#known-limitations)
- [Project layout](#project-layout)

---

## Quick start

### 1. Requirements

- Rust 1.85 or newer (the crate uses edition 2024): `rustup update`
- Docker (Docker Desktop on macOS), for Redis
- `python3` only if you use the demo script (`scripts/demo.sh`)

### 2. Start Redis in Docker

```bash
docker compose up -d                       # redis:7-alpine, port 6379
docker compose exec redis redis-cli PING   # → PONG
```

The crawler itself runs on the host, not in a container, and reaches Redis by IP address.

### 3. Build

```bash
cargo build --release                      # binary: ./target/release/crawl
```

### 4. Launch N nodes

Each node is one process. Start as many as you like, in separate terminals or in the
background, on one machine or on several:

```bash
# N = 3 on this machine
for i in 1 2 3; do ./target/release/crawl node & done
```

By default everything talks to `redis://127.0.0.1:6379`. Point a node (or the CLI) at
another Redis with `--redis` or the `REDIS_URL` environment variable:

```bash
./target/release/crawl node --redis redis://192.168.1.20:6379
```

To use nodes on **other machines**, start them with the Redis host's IP as above. The
`docker-compose.yml` already disables Redis's protected mode so other machines may connect.

### 5. Crawl

```bash
crawl() { ./target/release/crawl "$@"; }                    # shorthand for this shell

crawl submit https://quotes.toscrape.com/ https://books.toscrape.com/
crawl status <job>          # one snapshot
crawl status -f <job>       # follow until the job is done
crawl stats <job>           # the WebStats, once the job is done
```

### 6. Stop

```bash
pkill -f "crawl node"       # stop the nodes
docker compose stop         # stop Redis, keeping its data
docker compose down         # remove the container: this deletes all jobs and results
```

---

## The CLI

```text
crawl [--redis <url>] <command>

  node                 start a crawler node that joins the cluster (runs until stopped)
  submit <url>...      submit each URL as its own job; prints the job IDs and returns at once
  status <job>         print a snapshot of the job's progress
  status -f <job>      follow the job, printing a line whenever progress changes, until done
  stats <job>          print the job's WebStats (or say it isn't done yet)
  local <url>          crawl in this one process, without Redis (used as a reference)
```

A session looks like this (3 nodes; numbers from a real run):

```text
$ crawl submit https://quotes.toscrape.com/ http://127.0.0.1:8765/
job e070 https://quotes.toscrape.com/
job 9f8f http://127.0.0.1:8765/

$ crawl status e070
crawled 128    frontier 57     in flight 18  round 2   files 97     running

$ crawl status -f e070
[   0s] crawled 151    frontier 55     in flight 8   round 2   files 113    running
[   1s] crawled 200    frontier 7      in flight 21  round 3   files 156    running
...
[   4s] crawled 266    frontier 0      in flight 0   round 11  files 216    done

$ crawl stats e070
files: 216   extensions: 2   words: 35882
  html 214   css 2

$ crawl submit https://quotes.toscrape.com/
job e070 https://quotes.toscrape.com/ (already exists)
```

- **Job IDs** are 4 random hex characters. Submitting a URL that was already submitted
  prints the existing job's ID and crawls nothing new.
- **`status`** shows URLs crawled so far, URLs waiting in the frontier, URLs in flight, the
  current BFS round, files found so far, and `running` or `done`.
- **`stats`** prints extensions by count (highest first, ties alphabetical), so the output
  is identical on every run. For a job that isn't done it says so, rather than printing
  partial numbers. Results stay in Redis until Redis is cleared or the container is removed.
- **The CLI talks only to Redis**, never to the nodes, so it works however many nodes are
  running, even none.
- **Logs** go to stderr, results to stdout. Set the level with `RUST_LOG`, for example
  `RUST_LOG=distributed_crawler=debug` also logs every broken link and why it broke.

---

## How it works

### The big picture

```text
   crawl submit / status / stats              (CLI: reads and writes Redis only)
                  │
                  ▼
           ┌─────────────┐
           │    Redis    │   jobs, frontiers, seen sets, counters, stats
           └─────────────┘
             ▲    ▲    ▲
             │    │    │
          node 1 node 2 node 3 …                (each: 10 worker tasks, one shared
                                                 HTTP client, one Redis connection)
```

Every node runs **10 long-lived tokio worker tasks** that share one `reqwest::Client` and
one multiplexed Redis connection. Each worker handles one URL at a time, so a node never has
more than **10 requests in flight**. Each worker loops:

```text
pop a URL  →  fetch and parse it  →  complete it in Redis  →  (if it was the last URL of its round) advance
```

### Coordination model: BFS in lock-step rounds

Each job is a breadth-first search split into **rounds**. Round `k` has its own frontier
list. Workers on every node pop URLs from the current round's list; links they discover go
into round `k+1`'s list. Round `k+1` opens only once every URL of round `k` is completely
finished. A job is done when a finished round discovered nothing new.

Redis keys for one job (every key is namespaced by the job ID, so jobs never interfere):

```text
jobs:active              zset    active job IDs (score = submit time)
jobs:by_url              hash    base URL → job ID (submit de-duplication)
job:{id}:url             string  the job's base URL
job:{id}:status          string  running | done
job:{id}:round           string  current round k
job:{id}:frontier:{k}    list    URLs waiting in round k
job:{id}:remaining:{k}   string  round-k URLs not yet completely finished
job:{id}:seen            set     every URL ever claimed by this job
job:{id}:crawled         string  URLs finished so far
job:{id}:files           string  files found
job:{id}:words           string  words counted
job:{id}:exts            hash    extension → file count
```

### Each page is crawled once: `SADD` decides who owns a URL

When a worker finds a link, it runs `SADD job:{id}:seen <url>`. Redis executes commands one
at a time, so if two nodes discover the same link at the same moment, exactly one of them
gets `1` back. Only that worker pushes the URL onto the next frontier; everyone else gets
`0` and drops it. A URL therefore enters a frontier at most once per job, and a URL is popped
(`LPOP`, also atomic) by exactly one worker. No URL is fetched twice within a job.

### Knowing when a round, and a job, is done: a countdown

An empty frontier does **not** mean a round is over: another node may be halfway through a
page that is about to produce new links. So each round has a countdown,
`remaining:{k}` = the number of round-`k` URLs not yet completely finished.

When a worker finishes a URL, it runs two pipelines (one round trip each):

1. **Record and claim:** add the page's stats (`INCRBY files`, `INCRBY words`,
   `HINCRBY exts`), and `SADD` every discovered link (the replies tell us which links we
   claimed).
2. **Push, then count down:** `RPUSH` our claimed links onto `frontier:{k+1}`, `INCR crawled`,
   and finally `DECR remaining:{k}`.

The worker whose `DECR` returns **0** finished the last URL of round `k`, and only that worker
**advances** the job:

- if `frontier:{k+1}` is empty → the job is **done**: `SET status done` and `ZREM jobs:active`
  (in one `MULTI/EXEC`);
- otherwise → `SET remaining:{k+1} = LLEN frontier:{k+1}`, then `SET round k+1`
  (also in one `MULTI/EXEC`).

Two ordering rules make this correct:

1. **Every write for a URL (its stats and its children) happens before its `DECR`.**
   `DECR` means "this URL and everything it linked to are fully recorded". Otherwise the job
   could be marked done while the last page's links or stats were still on their way: the
   job would finish early, or `stats` would undercount. Redis runs one connection's commands
   in order, and pipeline 2 is only sent after pipeline 1 has completed.
2. **`advance` sets the next round's counter before it opens the round.** Otherwise a fast
   worker could start round `k+1` and `DECR` a counter that doesn't exist yet (→ `-1`), which
   the `SET` would then overwrite, and the round would never reach 0.

Because of rule 1, when round `k`'s counter reaches 0, `frontier:{k+1}` is complete, so
"next frontier empty" really does mean "nothing left anywhere". The cluster detects the end
of a job on its own, with no coordinator process and no manual step: whichever node happens
to finish the last URL decides.

**Popping is two commands** (`GET round`, then `LPOP frontier:{round}`), and the round may
advance in between. That is safe: a round only advances after every URL in its list was
popped and completed, so a worker holding a stale round number finds an empty list and just
looks again. It can never pop a URL into the wrong round.

### Several jobs at once

`jobs:active` lists every running job. Each worker scans the jobs starting at a rotating
offset and pops from the first one that has work, so all jobs make progress at the same time,
and workers fill the idle time at one job's round barrier with another job's pages. Since
every key is namespaced by job ID, jobs share nothing but the nodes.

### Submitting a job

`submit` claims a random job ID with `SET job:{id}:url <url> NX` (retrying on a collision),
then claims the URL with `HSETNX jobs:by_url <url> <id>`. If another submitter won that race,
we give our ID back and print theirs. The job's starting state (seen set, round 0 frontier,
counter, status, and finally `ZADD jobs:active`) is written in one `MULTI/EXEC`, so no node
ever sees a half-created job. `submit` then returns; it never waits for the crawl.

### How progress is tracked

`status` reads, in one read-only `MULTI/EXEC` so the numbers are a consistent snapshot:

| Shown | Computed as |
|---|---|
| crawled | `job:{id}:crawled` (incremented for every finished URL: files, broken links and redirects) |
| frontier | `LLEN frontier:{k}` + `LLEN frontier:{k+1}` (waiting now + already found for the next round) |
| in flight | `remaining:{k}` − `LLEN frontier:{k}` (popped but not yet finished) |
| round, files, running/done | `job:{id}:round`, `job:{id}:files`, `job:{id}:status` |

`status -f` polls the same snapshot once a second and prints a line whenever it changed,
then exits after printing the `done` line.

### Same answer for any N

What a URL contributes (file or not, extension, words, links) depends only on the URL and
the server's response, never on which node or worker crawled it. The seen set makes the set
of crawled URLs independent of discovery order, and stats are sums. So a job on N nodes gives
the same `WebStats` as on one node, as long as the site answers the same way both times (see
[Known limitations](#known-limitations)).

---

## Rules and corner cases

### What is a URL, and is it the same URL?

| Question | Rule |
|---|---|
| Fragments | dropped: `page.html#intro` = `page.html` |
| Relative links | resolved against the page they appear on |
| Normalisation | by the `url` crate: lowercase scheme and host, default ports removed, `.` and `..` resolved |
| Non-HTTP links (`mailto:`, `javascript:`, `tel:` …) | ignored |
| Query strings | kept: `page?id=1` and `page?id=2` are different files |
| `/docs` vs `/docs/` vs `/docs/index.html` | different URLs; no guessing (real redirects are followed, see below) |
| In scope? | plain string prefix: the URL must start with the job's base URL |
| `http` vs `https` on the base's host | a link on the same host as the base (and no explicit port) is rewritten to the base's scheme before the scope check, because servers behind HTTPS proxies often emit `http://` links. This was needed for quotes.toscrape.com, whose 50 author pages redirect to `http://` URLs. |

### What counts as a link

`href` or `src` of: `a`, `link`, `area`, `img`, `script`, `iframe`, `frame`, `source`,
`embed`. So images, stylesheets and scripts are found and counted as files too.

### Fetching: what exists, and what is HTML

- **One `GET` per URL.** The `Content-Type` header decides whether it's HTML; the body is only
  read for HTML (non-HTML files are never downloaded beyond their headers).
- **HTML** = `text/html` or `application/xhtml+xml`, whatever the URL looks like. A missing
  `Content-Type` is not HTML.
- **Exists** = a 2xx response. 4xx and 5xx responses, timeouts and connection errors are
  broken links and don't count.
- **Redirects** are not followed automatically. A `3xx` with a `Location` is treated as a
  newly discovered link (same scope check, same `SADD`); **the redirecting URL itself is not a
  file**. Redirect loops are impossible, because a URL can only be claimed once.
- **Timeouts:** connect 10 s, idle read 30 s, total 120 s. The wait for response headers
  adapts per host (TCP-style RTO: smoothed RTT + 4 × deviation, clamped to 2–30 s), so one
  stalled server doesn't hold up a whole round. Every URL finishes in bounded time, so every
  round finishes.
- **Retries:** up to 2 (after 0.5 s, then 1 s) for transport errors, timeouts and 5xx. 4xx is
  never retried. Redis commands are never retried (`SADD`/`DECR` are not idempotent).
- **Body cap:** HTML bodies are read up to 50 MB; beyond that we keep what we read and log a
  warning.
- **User-Agent:** `distributed-crawler/0.1.0`.

### Extensions

From the URL's last path segment, after its last `.`, lowercased: `JPEG` = `jpeg`, but `jpg`
≠ `jpeg`. The query string is ignored. No dot, or a trailing `/` (`/api/`, `/docs/intro`) →
`html`. The extension comes from the URL, while "is it HTML?" comes from `Content-Type`: a
`.php` page served as HTML counts as extension `php`, and its words are counted.

### Words

Only text nodes count, so tags, attributes and comments are excluded; text inside `script`,
`style` and `noscript` is skipped. Each text node is lowercased and split into words with
Unicode UAX #29 (the rules browsers and search engines use); a word counts if its first
character is `a`–`z`. So `Ant ant` is 2 words, `don't` is 1, and `state-of-the-art` is 4.
Bodies are decoded as UTF-8 (invalid bytes replaced), so pages in other encodings may count
slightly differently.

---

## Testing and results

```bash
cargo test                                  # unit tests (no Redis, no network)
docker compose up -d && cargo test -- --ignored   # Redis and live-network tests
```

38 tests: 25 run with plain `cargo test`; 13 more are marked `#[ignore]` because they need
Redis (10) or the network (3). The Redis tests cover job creation, submit de-duplication,
popping, `complete` (stats, child claims, countdown), a full two-round job lifecycle,
`status` and `stats`.

### Measured results

All runs with the release build. "Same answer" means the N=3 `WebStats` were byte-identical
to an N=1 run of the same site.

| Site | Result | N=1 vs N=3 |
|---|---|---|
| `https://quotes.toscrape.com/` | files 216, extensions 2, words 35,882 (html 214, css 2); 266 URLs crawled, 11 rounds | identical, every run; same as the single-process `crawl local` |
| this crate's own docs (`cargo doc`), served locally | files 191, extensions 9, words 18,027 (html 99, js 64, woff2 14, txt 6, css 3, svg 2, lock 1, md 1, png 1) | identical |
| `https://books.toscrape.com/` | files 3,203, extensions 5, words 424,316 (jpg 2000, html 1195, js 4, css 3, ico 1); 0 broken links, 50 rounds, 158 s on N=3 | N=3 only |

Speed on quotes.toscrape.com: about 61 s crawling one URL at a time, about 16 s with one node
of 10 workers, about 11 s with 3 nodes. The site is deep rather than wide (11 rounds), and
a BFS round can't start before the previous one ends, so extra nodes help less than on a
wide site.

In every run, `job:{id}:crawled` equalled `SCARD job:{id}:seen`: every claimed URL was
crawled exactly once.

---

## Demo script

`scripts/demo.sh` runs the whole demo automatically (Redis, nodes, the CLI, and every check
above), pausing between steps. It needs Docker and `python3`.

```bash
./scripts/demo.sh prep            # build, start Redis, N=1 reference runs (Redis DB 1)
./scripts/demo.sh                 # the demo; press Enter between steps
AUTO=1 ./scripts/demo.sh          # the same, without pauses
./scripts/demo.sh crawl <url>...  # crawl any sites in one command, with all the checks
./scripts/demo.sh clean           # stop nodes, wipe the live data (DB 0)
```

The demo starts 3 nodes, submits quotes.toscrape.com, this crate's docs (served locally by
`python3 -m http.server`) and the course's OOC API docs at once, follows them side by side,
then checks: same job for a re-submitted URL, `crawled` = `seen` for every job, which node
closed each round, and the N=3 stats against the N=1 reference. If a site's stats differ, it
lists why the broken links broke. `scripts/bench.sh <url> [counts...]` times one site at
several N (note: it runs `FLUSHALL`).

---

## Known limitations

- **Servers that refuse requests under load break "same answer for any N".** The course's
  OOC API docs (`https://cs.muic.mahidol.ac.th/courses/ooc/api/`, the full JDK 11 API) started
  answering our IP with `403 Forbidden` once we crawled them at speed: thousands of requests
  per run were refused, and each run saw a different set (506, 400, 296 files in three runs).
  The pages exist (they load from another network), so this is the server limiting us, not
  dead links. Because 4xx is treated as "broken" and never retried, the result depends on how
  hard we hit the server, and so on N. Coordination still held in those runs (`crawled` =
  `seen`). Retrying 403/429 with a back-off, or rate-limiting requests per host across the
  cluster, would reduce this, but no client can get the same answer from a server that keeps
  refusing it.
- **Deep sites are slow.** A chain of "next page" links is discovered one page per round, and
  each round waits for its slowest URL. books.toscrape.com needs 50 rounds for its 50-page
  catalogue. A shared work queue without rounds would remove the waiting at each barrier, but
  not the chain itself.
- **No crash recovery.** If a node is killed mid-crawl, the URLs it had popped are never
  completed, so that round's counter never reaches 0 and the job never finishes. (The extra
  challenge was not implemented; `docs/DECISIONS.md`, Decision 18, sketches a lease-based
  design.)
- **No politeness:** `robots.txt` is ignored and there is no per-host rate limit beyond
  10 requests in flight per node (as the assignment allows).

---

## Project layout

```text
src/
  main.rs         the `crawl` CLI (clap): node, submit, status [-f], stats, local
  worker.rs       the worker loop shared by every backend; run_node starts 10 workers
  coordinator.rs  one interface over the in-memory and Redis backends
  redis_coord.rs  everything in Redis: submit, pop, complete, advance, status, stats
  concurrent.rs   the same BFS state in memory (one process; used by `crawl local`)
  local.rs        the original one-URL-at-a-time crawler (the first reference)
  crawl.rs        crawl one URL: fetch → classify → parse → links in scope
  fetch.rs        HTTP: GET, Content-Type, redirects, timeouts, retries, body cap
  rtt.rs          adaptive per-host header timeouts (RFC 6298 style)
  parse.rs        HTML: links and word count (scraper, UAX #29)
  urls.rs         base URL, resolving, scope, scheme matching, extensions
  stats.rs        WebStats and its output format
docs/
  DECISIONS.md    every design decision, the options considered, and why
  REFERENCE.md    reference results used to check each step
scripts/
  demo.sh         the automated demo
  bench.sh        time one site at several cluster sizes
docker-compose.yml  Redis
```
