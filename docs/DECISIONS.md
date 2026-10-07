# Design decisions — Mini 1: Distributed Crawler

A log of every design decision, the options considered, and why we chose what we did.
This file is the source of truth for both chat planning and coding sessions, and it
feeds directly into the README.

---

## Goal (summary)

Given a URL (start page **and** base path), crawl every reachable file under that
base path and produce `WebStats`:

- `num_files` — unique URLs we found a link to that actually exist (any type)
- `ext_counts` / `num_exts` — files per lowercased extension; no extension → `html`
- `total_word_count` — total words (not unique) across all pages whose
  `Content-Type` is HTML; lowercase first, count only strings starting with `a–z`

The crawl runs on N ≥ 1 node processes coordinating through one Redis (in Docker).
Each URL is fetched at most once per job across the cluster, several jobs can run at
once, each node keeps ≤ 10 requests in flight, the cluster detects completion by
itself, and a 1-node run gives the same `WebStats` as an N-node run.

---

## Decision 1 — Coordination model: **BFS in lock-step rounds**

Each job has one frontier list per round. Nodes pop from round `k`; newly discovered
URLs go into round `k+1`. Round `k+1` starts only when round `k` is completely done.
The job is done when a finished round produced nothing new.

**Considered:**
- A — BFS rounds ✅
- B — one shared work queue + a global `pending` counter (no barrier, no idle time)
- C — hash-partitioned frontiers per node (needs fixed N and node IDs, still needs a
  global counter for termination)

**Why A:** the most familiar mental model; termination is easy to reason about one
round at a time; real systems use the same shape (Pregel supersteps, Nutch's
crawl cycles). **Known cost:** idle workers at each barrier while stragglers finish
(partly offset by Decision 4). B is a possible future upgrade, which is why
coordination code lives in its own module.

**Exactly-once mechanism (independent of model):** `SADD job:{id}:seen url` at
discovery. Redis executes commands one at a time, so exactly one node gets `1` and
owns the URL; everyone else gets `0` and skips it.

---

## Decision 2 — Round barrier: **per-round countdown counter**

`remaining:k` = number of round-`k` URLs not yet fully processed. Every node runs
`DECR remaining:k` after finishing a URL. The single node whose `DECR` returns `0`
advances the job.

**Considered:**
- (a) countdown ✅
- (b) "frontier empty AND inflight == 0" check — **racy**: two separate reads
  let a node slip in between (premature completion, or two nodes both advancing)
- (c) Lua scripts for atomic multi-step operations

**Why (a):** one atomic command decides "round over", so exactly one node advances.
It is the same idea as `sync.WaitGroup` / `CountDownLatch` / Celery chord counters,
and it keeps everything in Rust (no Lua).

### Invariants (must never be broken)

1. **Push children before `DECR`.** `DECR` means "I'm completely finished with this
   URL, including everything it links to." Breaking this undercounts the next round
   → the job finishes early with URLs stranded (Bug 1).
2. **In `advance`, `SET remaining:{k+1}` before `SET round k+1`.** Otherwise a node
   can start round `k+1` and `DECR` a missing key to `-1`, which gets overwritten
   → the counter never reaches 0 → the job hangs (Bug 2).

General rule: *finish every write others depend on before the write that lets them start.*

---

## Decision 3 — Concurrency within a node: **fixed pool of 10 worker tasks**

At startup each node spawns exactly 10 long-lived tokio tasks; each runs the worker
loop forever. Shared `reqwest::Client` and `redis::aio::MultiplexedConnection`
(both cheap to clone).

**Considered:** fixed pool ✅ · dispatcher + `Semaphore(10)` · `Stream` +
`buffer_unordered(10)`.

**Why:** the ≤ 10-in-flight cap holds by construction (10 tasks × 1 request each),
and each worker reads exactly like the design pseudocode. Cost: idle workers poll
Redis individually (harmless at this scale).

---

## Decision 4 — Multiple jobs: **round-robin over active jobs**

`jobs:active` is a sorted set (score = submit time). On submit: `ZADD`. When a job
finishes: `ZREM`. Each worker scans the active jobs starting at a rotating offset and
pops from the first job whose current round has work.

**Considered:** round-robin ✅ · oldest-first (starves later jobs) · one global ready
queue (moves complexity into `advance`, needs dedicated connections for blocking pops).

**Why:** fair (all jobs progress, demos well), keeps scheduling inside
`pop_next_url()` away from barrier code, and fills BFS barrier idle time with other
jobs' work. Correctness between jobs comes from namespacing every key by job ID.

---

## Decision 5 — Fetching: **GET, check `Content-Type`, read body only if HTML**

```
GET url (redirects NOT auto-followed — see 6B)
  3xx      → treat Location as a discovered link (6B); not a file
  not 2xx  → broken link; not a file
  2xx, not HTML → +1 file, +1 extension; drop response without reading body
  2xx, HTML     → read body (≤ cap), +1 file, +1 extension, count words,
                  extract links
```

**Considered:** GET + check ✅ · HEAD then GET (≈ 2 requests per HTML page; HEAD
poorly supported by some servers) · guess by extension then verify (3 code paths).

**Why:** this is the traditional crawler approach (Scrapy, Nutch, Googlebot): one
request per URL, and the real `Content-Type` always decides. HEAD-first is the
link-checker tradition, which suits our non-HTML files but not our mostly-HTML
workload.

**Guardrails:**
- **Body cap: 50 MB** for HTML bodies, read in chunks; on hitting it, keep what was
  read and **log a warning** (`WARN truncated <url>`). Deterministic, so the
  "same answer for any N" requirement still holds. Expected never to trigger on
  real sites.
- **Request timeout** on the shared client, so every URL finishes in bounded time
  → every `DECR` eventually happens → no round can hang forever.
- HTML = `Content-Type` starting with `text/html` (decide about
  `application/xhtml+xml` during implementation; note it in the README).

---

## Decision 6 — URL rules

### Fixed by spec / `url` crate
- Drop `#fragment`.
- Resolve relative links with `Url::join` against the page URL.
- `url` crate normalizes scheme/host case, default ports, and `.`/`..` segments.
- Skip non-HTTP(S) links (`mailto:`, `javascript:`, `tel:` …).

### 6A — What counts as a link: **explicit element list**
`a[href]`, `link[href]`, `area[href]`, `img[src]`, `script[src]`, `iframe[src]`,
`frame[src]`, `source[src]`, `embed[src]`.
(Considered: only `<a href>` — misses images/CSS/JS; every `href`/`src` attribute —
picks up oddities like `<base href>`.)

### 6B — Redirects: **a redirect is a newly discovered link**
Auto-follow disabled (`reqwest::redirect::Policy::none()`). On `3xx`, the `Location`
URL goes through the normal pipeline: resolve → base-path check → `SADD` → push to
the next round. **The redirecting URL itself is not a file** (it's only a pointer).
- Traditional crawler approach (Heritrix, Nutch, Scrapy).
- Dedup and scope stay correct; redirect loops are impossible because `SADD` returns 0.
- Cost: each redirect hop takes one extra round.

### Quick rules
| Question | Rule |
|---|---|
| Query strings | Kept — `page?id=1` and `page?id=2` are different files |
| `/docs` vs `/docs/` vs `/docs/index.html` | Different URLs; no guessing (real redirects handled by 6B) |
| Base-path check | Plain string prefix on the normalized URL |
| Extension | Last path segment, after the last `.`, lowercased; query ignored; no dot or trailing `/` → `html` |
| Exists | 2xx only (3xx handled by 6B) |

Extension comes from the **URL**; "is HTML?" comes from **`Content-Type`**. A `.php`
page served as HTML counts as extension `php`, and its words are counted.

---

## Redis layout (per job)

```
jobs:active               zset   active job IDs, score = submit time
job:{id}:url              string base URL / start URL
job:{id}:seen             set    every URL ever claimed (SADD)
job:{id}:round            string current round number k
job:{id}:frontier:{k}     list   URLs to crawl in round k
job:{id}:remaining:{k}    string round-k URLs not yet fully processed
job:{id}:status           string running | done
(+ stats keys — to be designed)
```

On submit: `seen = {base}`, `frontier:0 = [base]`, `remaining:0 = 1`, `round = 0`,
`status = running`, `ZADD jobs:active`.

## Worker loop

```
loop:
    (job, k, url) = pop_next_url()           # round-robin over jobs:active
    if none: sleep ~100 ms; continue

    fetch + classify url (Decision 5), update stats
    for each discovered link (or redirect Location):
        resolve, normalize, base-path check
        if SADD job:seen link == 1:
            RPUSH job:frontier:{k+1} link    # children FIRST (invariant 1)

    if DECR job:remaining:k == 0:
        advance(job, k)

advance(job, k):
    n = LLEN job:frontier:{k+1}
    if n == 0:
        SET job:status done; ZREM jobs:active job
    else:
        SET job:remaining:{k+1} n            # counter FIRST (invariant 2)
        SET job:round k+1
```

---

## Decision 7 — Project structure: **one package, library + binary**

`src/lib.rs` holds all crawler logic; `src/main.rs` is a thin CLI layer that calls
into the library. Package `distributed-crawler`, binary `crawl` (`[[bin]]` in
Cargo.toml).

**Considered:** single binary crate (no integration tests) · lib + bin ·
Cargo workspace (overkill for one binary).

**Why:** the most common layout at this size; keeps CLI parsing separate from
crawler logic; `tests/` can import the library for the "same answer for any N" check.

---

## Decision 8 — Git workflow: **GitHub flow**

`main` always builds and works. Each roadmap step or feature gets a short-lived
branch (e.g. `single-process`), merged into `main` via a pull request
when it works. Small, focused commits with descriptive messages.

**Considered:** GitHub flow · git flow (`develop` branch; too heavy solo) ·
commit straight to `main` (shows no branching).
---

## Still open (implementation-level, decide while coding)
- How partial stats are stored in Redis (`INCRBY` / `HINCRBY` per job) and when
  `WebStats` is assembled
- Job ID format, and how `submit` detects an already-submitted URL
- What `status` shows (crawled / frontier / in flight) and how `-f` polls
- `application/xhtml+xml`: HTML or not?
- Exact word-splitting rule ("strings that begin with a–z")


## Decision 9 — Error handling: **anyhow**

Fallible functions return `anyhow::Result<T>`; errors get context with
`.context()` / `.with_context()`; `bail!` for our own error conditions.
**Considered:** anyhow ✅ · thiserror (custom enum; more boilerplate) ·
`Box<dyn Error>` (no context, `Send` pitfalls with tokio).
**Why:** we rarely need to match on error kinds; a failed fetch just means
"broken link, move on".

---

## Decision 10 — Word counting

- **10A:** only text nodes count (tags, attributes, comments excluded by
  construction); text inside `script`, `style`, `noscript` is skipped.
- **10B:** lowercase the text, split into words with Unicode UAX #29
  (`unicode-segmentation`'s `unicode_words()`, the same rules as Lucene /
  Elasticsearch / browsers), count words whose first character is `a–z`.
  Words are counted per text node, so adjacent elements never merge words.
**Considered (10B):** whitespace split (`wc -w` style; loses words after
punctuation) · runs of a–z only (splits `don't`, truncates `café`) ·
hand-written letters/digits/apostrophe rule · UAX #29 ✅

## Decision 11 — Stats output: **count descending, ties alphabetical**

`Display` for `WebStats` prints a summary line, then extensions on one line
sorted by count (highest first), ties broken alphabetically, so output is
identical on every run (HashMap iteration order is random).
**Considered:** count desc ✅ · alphabetical · one extension per line.

## Decision 12 — Fetch behaviour

- **12A Timeouts:** connect 10 s, read (idle) 30 s, total 120 s. Every URL
  finishes in bounded time, so every `DECR` happens and no round hangs.
  Handles fail-slow servers (Lecture 2).
- **12B Retries:** up to 2 retries (0.5 s, then 1 s backoff) for transport
  errors, timeouts and 5xx; 4xx never retried. This is best-effort RPC
  (Lecture 5), safe because GET is read-only. **Redis commands are never
  retried** (DECR/SADD are not idempotent; at-most-once issues).
- **12C HTML:** `Content-Type` of `text/html` or `application/xhtml+xml`;
  missing Content-Type = not HTML.
- **12D User-Agent:** `distributed-crawler/0.1 (course project)`.
- One shared `reqwest::Client` (cloned per worker) reuses connections:
  "latency more troublesome than bandwidth" (Lecture 5).
- Bodies decoded as UTF-8 (lossy); non-UTF-8 pages may count slightly
  differently (README note).

---

## Decision 13 — Adaptive header timeouts (TCP-style)

The wait for response **headers** adapts per host, using TCP's RTO algorithm
(RFC 6298): SRTT/RTTVAR as EWMAs (α = 1/8, β = 1/4), timeout = SRTT + 4·RTTVAR.
Guardrails:
1. Only time-to-headers is adaptive; the body keeps the fixed idle (30 s)
   and total (120 s) limits, so large pages are never cut by the estimate.
2. Clamped to [2 s, 30 s]; unmeasured hosts use 30 s.
3. Doubles on each retry (like TCP's backoff), capped at 30 s.
Per-host table (one per node, in memory, behind a std `Mutex` never held
across `.await`). Timed-out attempts are not sampled (Karn's algorithm).
**Considered:** fixed timeouts only · adaptive with guardrails ✅ · adaptive
with no hard limits (unbounded).
**Why:** a stalled request no longer blocks a BFS round for 120 s
(mitigates the straggler cost of Decision 1), while the guardrails keep
false timeouts unlikely, protecting "same answer for any N".

---

## Decision 14 — Concurrency within a node: **shared Redis-shaped state behind a Mutex**

`concurrent.rs`: a `State` struct with one field per future Redis key
(`seen`, `round`, `frontier:{k}`, `remaining:{k}`, `status`, stats), shared by
10 worker tasks as `Arc<Mutex<State>>`. Each lock acquisition corresponds to
one Redis command (or short sequence) in Step 4. The lock is never held across
`.await` (the HTTP request runs unlocked).
**Considered:** shared state + lock ✅ · coordinator task + channels (actor;
wrong shape for Redis) · per-round spawn + `join_all` (skips the countdown).
**Why:** Lecture 5's progression — same BFS loop, "concurrent data structures"
(Step 3) → "centrally-synchronized concurrent data structures" (Step 4, Redis).

### Invariant 1 (updated)
**All writes for a URL — its stats AND its children — happen before its
`DECR remaining:k`.** Otherwise the job can be marked done while the last
URL's stats are still missing, and `crawl stats` would under-count.
`State::complete` enforces the order by construction.

---

## Decision 16 — Scheme normalization on the base's host

Discovered links (and redirect targets) on the base's **host** get the base's
**scheme** before the scope check and before dedup (`urls::match_base_scheme`).
Links with an explicit non-default port, or on other hosts, are untouched.
**Why:** servers behind HTTPS proxies often emit `http://` links/redirects.
quotes.toscrape.com 308-redirects every `/author/X` to `http://…/author/X/`;
the strict string prefix silently dropped all 50 author pages.
**Considered:** strict prefix (silent data loss) · scheme-insensitive scope but
fetch as written (extra hop, double counting http+https) · rewrite to base
scheme ✅ (no extra hop, http/https duplicates collapse). If a page exists only
over the other scheme, it shows up as `broken` (fails loudly, not silently).

---

## Decision 17 — Job IDs and submit de-duplication

- **IDs:** random 4-hex-char strings (e.g. `7f3a`), claimed with `SET job:{id}:url <url> NX`;
  on collision, draw another (birthday odds: ~0.08% for 10 jobs; handled, never corrupts).
- **Same URL → same job:** `HSETNX jobs:by_url <normalized url> <id>` decides atomically.
  A fast-path `HGET` is only an optimization. If we lose the race, we `DEL` our claimed ID
  and return the winner's.
- **Job creation:** all starting keys written in one `MULTI/EXEC` transaction, with
  `ZADD jobs:active` last — no node ever sees a half-created job.
**Considered:** `INCR` counter IDs (unique by construction, simplest) · random hex ✅
(matches the spec's look; atomic claim + retry) · hash-of-URL IDs (deterministic,
but truncated hashes can collide and wrongly merge two URLs).


### Why the `GET round` → `LPOP frontier:{k}` gap is safe
Popping is two commands, so the round may advance between them. Safe because:
1. `frontier:k` only grows *before* round k starts (pushes come from round k−1,
   all before their `DECR`, by invariant 1).
2. Round k advances only after `remaining:k` hits 0, i.e. every URL in
   `frontier:k` was popped and completed — so the list is already empty.
A stale `k` therefore finds an empty list and the worker simply retries.
It can never pop a URL into the wrong round.

---

## Decision 18 — Stats in Redis: **one key per stat**

`job:{id}:files` (INCRBY), `job:{id}:words` (INCRBY), `job:{id}:exts` (HASH,
HINCRBY ext 1); `num_exts` = `HLEN exts`. Reading stats = GET, GET, HGETALL.
**Considered:** one key per stat ✅ · one mixed hash (needs prefix parsing) ·
per-URL results hash (idempotent but O(URLs) extra memory and a full scan).
**Extra-challenge route (not built):** keep this layout; make crash-safety come from
*how* results are committed — `LMOVE` frontier→processing + lease key with token/TTL,
then a `WATCH`-guarded `MULTI/EXEC` commit (stats, child pushes, `LREM processing`,
`DEL lease`, `DECR`) that is rejected if the lease changed. `seen` becomes a hash
url → claiming parent so a retried parent can re-push its own children. Needs one
connection per worker (WATCH is per-connection). The round barrier keeps working:
`remaining:k` only drops on a successful commit.

---

## Decision 19 — `complete` as **two pipelines**

Pipeline 1: stats INCRBY/HINCRBY + one `SADD seen` per child (replies say which
children we claimed). Pipeline 2: one `RPUSH frontier:{k+1}` of our claimed children,
then `DECRBY remaining:k`. Two round trips per URL regardless of link count.
Invariant 1 holds because pipeline 1 completes before pipeline 2 is sent, and Redis
executes one connection's commands in order.
**Considered:** one command at a time (~2 round trips per link) · two pipelines ✅ ·
one MULTI/EXEC (impossible: RPUSH depends on SADD replies, which would need Lua).
**Key insight:** our invariants are *ordering* rules, so the worker never needs
multi-command atomicity — only order, which pipelines preserve.

---

## Decision 20 — `advance` writes in a MULTI/EXEC transaction (order kept inside)

Next round: `SET remaining:{k+1} n` then `SET round k+1` inside `MULTI/EXEC`.
Done: `SET status done` + `ZREM jobs:active` inside `MULTI/EXEC`.
**Why:** invariant 2 already makes the ordered writes safe; the transaction adds
defense in depth (no command can run between them, so even a future accidental
reordering couldn't reintroduce Bug 2) at zero cost (still one round trip), and keeps
`status` and `jobs:active` from ever disagreeing.
**Considered:** ordered pipeline only (correct; relies solely on invariant 2) ·
ordered + transaction ✅.
`LLEN frontier:{k+1}` is exact because all pushes into it happen before round k's
last DECR (invariant 1), and nobody pops it until `round` is set.

---

## Decision 21 — `status` numbers

- **crawled** = explicit counter `job:{id}:crawled` (INCRBY in `complete`'s second
  pipeline, before the DECR) — every finished URL: files, broken links, redirects.
- **frontier** = `LLEN frontier:k + LLEN frontier:{k+1}` (waiting now + found for next round).
- **in flight** = `remaining:k − LLEN frontier:k` (round-k URLs being crawled right now).
- Also shown: round, files found so far, running/done.
The five reads happen in one read-only `MULTI/EXEC`, so a snapshot is self-consistent.
**Considered:** derive crawled from `SCARD seen` (no new key, but briefly over-counts
between `complete`'s two pipelines) · explicit counter ✅ (exact, no extra round trip).
`stats` returns NoSuchJob / NotDone / Done(WebStats) — never partial numbers.

---

## Decision 15 — Code structure: **B2, enum dispatch**

`Coordinator` enum with `Memory` (Arc<Mutex<State>>, one job) and `Redis`
(MultiplexedConnection + per-worker base-URL cache) variants; ONE worker loop in
`worker.rs` drives both. Built "pieces first, unify last": every Redis operation was
written and tested as a plain function before the enum existed.
**Considered:** two separate loops (A) · trait + generics (B1; async-trait `Send`
complexity) · enum dispatch ✅ (one loop, no trait/`Send` detour; ideal for a fixed,
small set of backends) · Redis only (C).
`complete` and `advance` are separate calls for both backends — safe because nobody
can pop round k+1 until `advance` sets the round (the invariants, not a lock).

## Decision 22 — `status -f`: **poll once a second, print on change**

`status -f` calls the same `read_status` as `status` every 1 s, prints a line only when
the rendered status changed, and exits after printing the `done` line.

**Considered:** polling ✅ · pub/sub (`PUBLISH` after every URL; fire-and-forget,
needs a dedicated subscriber connection and a read-then-subscribe handshake so a
`done` isn't missed; changes the nodes) · keyspace notifications (changes the Redis
config, same lost-message issues).

**Why:** the spec endorses polling; it reuses tested code; no node or Redis changes.
Cost: up to 1 s latency and one atomic read per second per follower (negligible).

## Decision 23 — Logging: **`tracing` + `tracing-subscriber`**

Round progress / job done / node start → `info`; truncated body → `warn`;
broken links → `debug`. Logs go to stderr with UTC timestamps; results go to stdout.
Level set by `RUST_LOG` (default `info`).

**Considered:** keep `eprintln!` (no levels or timestamps) · `tracing` ✅ ·
`log` + `env_logger` (older, simpler).

**Why:** clean demo output by default with detail on demand; it's the tokio
ecosystem's standard, the same one reqwest and hyper use.
