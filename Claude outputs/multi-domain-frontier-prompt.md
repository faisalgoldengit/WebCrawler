# Task: Multi-domain crawling with a per-domain frontier (polite, no busy-spin, crash-safe)

## Context
Kotlin multi-module Gradle project: `:core` (RedisClient, RedisKeys, Config, DB), `:crawler`
(Main.kt, QueueRecovery.kt), `:api` (Ktor; only `seeds/SeedQueue.kt` changes in this task).
Jedis 5.1.0, kotlinx-coroutines 1.10.2, Testcontainers 1.21.4. Redis >= 6.2.

Read these files fully before planning: `crawler/src/main/kotlin/Main.kt`,
`crawler/src/main/kotlin/QueueRecovery.kt`, `crawler/src/main/kotlin/RobotService.kt`,
`core/src/main/kotlin/data/RedisClient.kt`, `core/src/main/kotlin/Config.kt`,
`api/src/main/kotlin/seeds/SeedQueue.kt`.

Current behaviour:
- One shared queue `crawler:queue`. Workers take URLs with BLMOVE into their own processing list
  `crawler:processing:{workerId}` (reliable queue: ack only on completion, retry/reaper/drain on
  failure, heartbeat per instance, attempts hash + dead-letter list). KEEP these guarantees.
- `processUrl` drops every URL whose host != a hardcoded start domain, so only one site is crawled.
- Politeness is a `ratelimit:{host}` key (SET NX PX). When the domain is busy the URL is pushed
  back to the queue (`requeueRateLimited`), so workers busy-spin and throughput is ~1 page per
  crawl-delay no matter how many workers run.
- robots.txt is checked for every discovered link before it is enqueued.
- The page cap is `VisitedSize() > maxPages` (counts discovered URLs, check-then-act race).
- The API pushes seeds straight onto `crawler:queue`.
- Two URL normalisers exist: OkHttp-based `normalizeUrl` (crawler) and `normalizeSeedUrl` (api).

## Goal
Crawl many domains concurrently. Per host: at most ONE request in flight, and at least
crawl-delay between the END of one request and the START of the next. Workers never pick up
work they are not allowed to do (no requeue spin). No URL is ever lost (at-least-once).

## Design (do not change it without asking me; if you find a flaw, stop and explain it)

### Redis layout (all names in `RedisKeys`)
| Key | Type | Meaning |
|---|---|---|
| `crawler:frontier:{host}` | LIST | URLs waiting for this host. Producers LPUSH, claim RPOPs (FIFO). |
| `crawler:domains:ready` | ZSET | host -> epoch ms when the host may next be claimed. |
| `crawler:domains:holder` | HASH | host -> workerId currently holding the host. |
| `crawler:allowed_hosts` | SET | crawl scope. A seed adds its host. Links to other hosts are ignored. |
| `crawler:frontier:size` | STRING counter | total URLs across all frontier lists (for the gauge). |
| `crawler:claimed` | STRING counter | URLs claimed so far (page cap). |
| `crawler:processing:{workerId}` | LIST | unchanged key. Entries are now `host + "\t" + url`. |
| `crawler:attempts` / `crawler:dead` | HASH / LIST | unchanged, keyed by url (not the payload). |
| `visited:urls` | SET | unchanged. |

`host` is always the lower-cased host from the single normaliser (see "URL normalisation").
A tab cannot appear in a normalised URL or a host, so `\t` is a safe separator.

### Lua scripts (atomic; every timestamp comes from `redis.call('TIME')`, never from the JVM clock)
Load each once with SCRIPT LOAD and call with EVALSHA (fall back to EVAL on NOSCRIPT).
Scripts touch keys computed inside them (`crawler:frontier:..host`), which is fine on a single
Redis but not Redis Cluster. Document this in a comment.

1. **ENQUEUE (batch).** ARGV = pairs of (host, url) for one page's links or a list of seeds.
   For each pair, in this order:
   - if host is not in `allowed_hosts`: count as `out_of_scope` and do NOT add to `visited:urls`
   - if `SADD visited:urls url` == 0: count as `duplicate`
   - else: LPUSH `crawler:frontier:{host}` url, INCR `frontier:size`,
     `ZADD crawler:domains:ready NX <now> host`. NX matters: a host that is held or cooling down
     must keep its future score.
   Return the counts {new, duplicate, out_of_scope}.
   A **force** variant (skips the SADD; used by requeue paths and the legacy migration) pushes
   and does the ZADD NX.

2. **CLAIM.** Input: workerId, processingKey, holdMs, maxPages.
   - If `crawler:claimed` >= maxPages, return `{"CAP"}`.
   - Loop (at most 10 candidates): take the lowest-scored host with score <= now
     (`ZRANGEBYSCORE ready -inf now LIMIT 0 1`). Lowest score first gives fair round-robin.
     - RPOP its frontier. If empty: ZREM the host from ready, HDEL holder, try the next candidate.
       A host is ONLY removed here, when it is ready AND empty. Never remove a host that is
       held or cooling down.
     - Otherwise: LPUSH processingKey `host\turl`, DECR `frontier:size`, INCR `claimed`,
       `ZADD ready XX <now + holdMs> host`, `HSET holder host workerId`,
       return `{"URL", host, url}`.
   - If no candidate: if ready is empty return `{"EMPTY"}`, else return
     `{"WAIT", <earliest score - now>}`.

3. **RELEASE.** Input: host, workerId, delayMs.
   Only if `HGET holder host == workerId`: HDEL holder, `ZADD ready XX <now + delayMs> host`.
   Otherwise do nothing (the hold already expired and someone else owns the host: fencing).
   Keep the host in `ready` even if its frontier is empty, so the cooldown is respected by URLs
   that arrive later. CLAIM removes it after the cooldown if it is still empty.

4. **RETRY** (live worker, unexpected exception) and **REAP** (dead instance), replacing the
   current scripts: same attempt-counting and dead-letter logic as today, but split the payload
   into host and url, and requeue with the force-enqueue logic (LPUSH frontier, INCR size,
   ZADD NX ready now). RETRY must LREM the exact payload first and return NOT_FOUND if it is
   gone (no duplicates).

5. **DRAIN** (graceful shutdown only, no attempt counting): pop each payload and force-enqueue it.

6. **ACK**: LREM the exact payload from the processing list; HDEL attempts when the URL is done.

### Worker loop (replaces `takeUrl` / `runWorker` internals)
```
loop while running:
  r = CLAIM(workerId, processingKey, holdMs, maxPages)
  CAP   -> stop this worker
  EMPTY -> sleep min(CLAIM_MAX_WAIT_MS, ...) + jitter; count idle time; stop after IDLE_EXIT_MS
           of continuous EMPTY (WAIT is NOT idle: domains are only cooling down)
  WAIT  -> sleep clamp(waitMs, 20, CLAIM_MAX_WAIT_MS) + random 0..50 ms jitter
  URL   -> process(host, url), then ack / retry exactly like today:
           ack only after normal completion (inside NonCancellable),
           CancellationException is rethrown without ack,
           other exceptions -> RETRY.
```
Keep the existing `catch (e: CancellationException) { throw e }` blocks.

### Processing one claimed URL (inside the host's slot)
1. Get the robots policy for the host. Use an in-process LRU cache (e.g. 1,000 hosts) of parsed
   policies in front of the Redis cache. Fetching robots.txt now happens only inside a slot,
   so it is polite. Record whether any HTTP request was made to the host in this slot.
2. If the URL is disallowed: outcome DONE, no page request.
3. Otherwise fetch the page.
4. Immediately after the network call returns or throws (NOT after parse/save), call RELEASE in
   a `finally` wrapped in `withContext(NonCancellable)`:
   - delayMs = 0 if no HTTP request was made to the host in this slot
   - otherwise `clamp(robotsCrawlDelay ?: MIN_CRAWL_DELAY_MS, MIN_CRAWL_DELAY_MS, MAX_CRAWL_DELAY_MS)`,
     logging when the cap is applied.
   RELEASE must run exactly once per claim on every path: success, failure, cancellation,
   disallowed.
5. Parse, save (log the real DB exception and increment `crawler.index.errors` instead of
   `println`), extract links, normalise each, and call ENQUEUE once with all (host, url) pairs.
   No robots check per link.

Delete: `isDomainAvailable`, `requeueRateLimited`, the `ratelimit:` keys, the start-domain check,
`VisitedSize()` as the cap, and `UrlOutcome.REQUEUED` if nothing uses it any more.

### Crash and startup behaviour
- Hold time `DOMAIN_HOLD_MS` defaults to 2 x request timeout + 5 s (it may cover a robots.txt
  fetch and a page fetch). If a worker dies, its host becomes claimable when the hold expires;
  the URL itself is recovered by the reaper as today.
- Worker startup: leftovers in its own processing list mean the previous process with that id
  crashed (a graceful shutdown drains). Recover them with REAP semantics (count attempts),
  NOT DRAIN.
- `defaultInstanceId()` gets a random 8-character suffix (`<host>-<pid>-<rand>`) so a restarted
  container never reuses a dead instance's id.

### Scope and seeding
- Config `SEED_URLS` (comma-separated; fall back to `SEED_URL`). At startup: SADD each seed host
  to `allowed_hosts`, then ENQUEUE the seeds.
- `api/.../SeedQueue.kt`: RedisSeedQueue adds the seed hosts to `allowed_hosts`, then calls the
  same ENQUEUE (through a `RedisClient` function in `:core`). The response keeps the
  accepted / alreadySeen meaning. Update the API's tests and fakes.
- One-time migration on crawler startup: if the legacy `crawler:queue` has entries,
  force-enqueue each one (atomically per URL) into its host's frontier and add its host to
  `allowed_hosts`. Log how many were moved.

### URL normalisation
Move to a single function in `:core` that returns the normalised URL and its lower-cased host
(or null): http/https only, lower-case scheme and host, default port removed, fragment and
user-info removed, empty path -> "/". Use it in link extraction, config seeds and the API.
Delete the other implementation. Keep or merge the existing tests for both (`NormaliseUrlTest`,
`NormalizeSeedUrlTest`).

### Config (env, validated at startup with clear `require` messages)
`SEED_URLS`, `MIN_CRAWL_DELAY_MS`=500, `MAX_CRAWL_DELAY_MS`=30000,
`DOMAIN_HOLD_MS` (default computed as above), `CLAIM_MAX_WAIT_MS`=1000, `IDLE_EXIT_MS`=60000.
Use `config.userAgent` for both robots matching and a real `User-Agent` header on every request.

### Metrics (`CrawlerMetrics`)
- gauges: `crawler.frontier.size` (from the counter key), `crawler.domains.tracked` (ZCARD ready),
  `crawler.domains.held` (HLEN holder)
- `crawler.claim.result` counter, tag result = url|wait|empty|cap
- `crawler.claim.duration` timer
- `crawler.domain.slot.duration` timer (claim to release)
- `crawler.enqueue.result` counter, tag result = new|duplicate|out_of_scope
- `crawler.index.errors` counter
- remove the queue-length gauge on `crawler:queue`

## Accepted trade-offs (document in comments, don't "fix")
- At-least-once: a URL can be crawled twice after a crash or a missed heartbeat; saves are upserts.
- The Ktor client follows redirects, so a redirect to another host is fetched outside that
  host's slot. Phase 2 below fixes this.
- Politeness is per host name, not per IP or per registered domain (www.x.com and x.com are
  separate hosts).
- The visited set and the frontier lists grow without bound for now.
- Lua scripts use keys not passed in KEYS: single Redis only, not Redis Cluster.

## How to work
1. Plan mode first: show the plan, the files you'll touch, the new public functions and the Lua
   scripts in full. Wait for my approval.
2. Tests FIRST (Testcontainers, `GenericContainer("redis:7-alpine")`); show them failing:
   - ENQUEUE: new / duplicate / out_of_scope counts; out-of-scope URLs are NOT in `visited:urls`
   - ENQUEUE on a held or cooling-down host does not change its score (ZADD NX)
   - CLAIM: FIFO within a host; the lowest score is claimed first across hosts; a held host is
     never claimed; a ready host with an empty frontier is removed; WAIT returns the correct
     delay; EMPTY; CAP stops exactly at maxPages even with 20 concurrent claimers
   - RELEASE: a non-holder's release is ignored; release with an empty frontier keeps the host
     until its cooldown passes, and then CLAIM removes it
   - **Politeness under concurrency**: 20 workers, 1 host, a fake fetch taking 300 ms, crawl delay
     200 ms. Record start/end times. Assert no two fetches overlap and every gap between one
     fetch's end and the next fetch's start is >= 200 ms (allow 20 ms tolerance).
   - **Parallelism**: 3 hosts, 10 workers, the same fake fetch: about 3 fetches in flight;
     throughput roughly 3x the single-host test.
   - A link to a host that is currently held does not make it claimable before its cooldown.
   - RETRY, REAP and DRAIN put the URL back in its host's frontier and add the host back to
     `ready`; attempts are counted for RETRY and REAP, not for DRAIN; dead-letter after MAX_ATTEMPTS.
   - Startup leftovers are recovered with attempt counting.
   - The legacy `crawler:queue` migration moves every URL into the right frontier.
   - RELEASE runs exactly once on success, fetch failure, disallowed URL and cancellation.
   Make the fetch function injectable so the tests need no network.
3. Implement, run `./gradlew test` for all modules, fix failures.
4. Give me a manual test: seed `https://quotes.toscrape.com/` and `https://books.toscrape.com/`,
   run 2 instances with WORKERS=10, then:
   (a) Redis commands to watch `crawler:domains:ready` (ZRANGE WITHSCORES) and `crawler:domains:holder`
   (b) the PromQL to show pages/s, claim results and held domains
   (c) `kill -9` one instance mid-crawl and the commands showing its URL reaped and its host
       claimable again after DOMAIN_HOLD_MS
5. Small commits with clear messages, in this order: normaliser, Lua scripts + RedisClient + tests,
   worker loop and processUrl, scope/seeding/API, migration, metrics, config/README.
6. At the end, explain in 8–10 bullets: how a URL moves through the system, why each script
   is atomic, and what happens in each failure case. I will use these in interviews.

## Phase 2 (separate commit, only after phase 1 is merged; ask me first)
Set `followRedirects = false` on the HTTP client. On a 3xx with a Location header, normalise the
target and ENQUEUE it (outcome DONE), so every request to every host goes through that host's slot.
