# Task: Complete, consistent metrics for the crawler, the API and the infrastructure

## Context
Multi-module Kotlin project (`:core`, `:crawler`, `:api`) with Micrometer + Prometheus registry
(`core/metrics/MeterRegistryFactory.kt` turns on percentile histograms for timers whose names start
with `crawler.` or `search.`). Prometheus + Grafana run from `monitoring/docker-compose.yml`;
only the Prometheus data source is provisioned, no dashboards.

Read first: `crawler/metrics/CrawlerMetrics.kt`, `crawler/Main.kt`, `crawler/QueueRecovery.kt`,
`crawler/RobotService.kt`, `core/data/RedisClient.kt`, `core/data/FrontierScripts.kt`,
`core/data/db/DatabaseFactory.kt`, `core/metrics/*`, `api/Application.kt`, `api/Plugins.kt`,
`api/metrics/SearchMetrics.kt`, `api/stats/StatsRepository.kt`, `monitoring/**`.

Already exists (keep, fix only where listed below):
- crawler: `crawler.fetch.duration{outcome}`, `crawler.pages.crawled{outcome}`, `crawler.index.duration`,
  `crawler.index.errors`, `crawler.reaper.requeued`, `crawler.dead_lettered`, `crawler.claim.result{result}`,
  `crawler.claim.duration`, `crawler.domain.slot.duration`, `crawler.enqueue.result{result}`,
  gauges `crawler.frontier.size`, `crawler.domains.tracked`, `crawler.domains.held`, `crawler.inflight`, JVM.
- api: Ktor `MicrometerMetrics` (HTTP server timings), `search.db.query{terms}`, `search.matches`.
  JVM metrics are OFF in the API (`bindJvmMetrics = false`).

## Rules for every meter (enforce them, and put them in a comment at the top of each metrics class)
- Tags only from a small fixed set of values. NEVER a URL, host, path, query text, instance UUID or
  exception message as a tag. Exception tags use the simple class name, mapped to `other` outside a
  known list.
- Names: lowercase dot-separated, base units (Micrometer exports `_seconds`, `_bytes`, `_total`).
- Every meter gets a description. All meters of one class are registered in that class's constructor,
  so `/metrics` lists them even at zero.
- Gauges that call Redis or Postgres must be cheap (O(1) commands, one round trip) and must not throw:
  catch, log at most once a minute, and return NaN.

## 1. Crawler: add or change

| Meter | Type, tags | Where |
|---|---|---|
| `crawler.fetch.duration`, `crawler.pages.crawled` | change tag `outcome` to: success, http_4xx, http_5xx, http_3xx_other, not_html, timeout, network_error | `fetchPage`: keep exactly one record per fetch |
| `crawler.page.bytes` | DistributionSummary, histogram | after reading the body |
| `crawler.parse.duration` | Timer | `parseHtml` |
| `crawler.url.duration` | Timer, tag result = saved, disallowed, no_page, error | whole `processUrl` |
| `crawler.robots.lookup` | Counter, tag source = lru, redis, fetched | `RobotsTxtService.policyFor` |
| `crawler.robots.decision` | Counter, tag result = allowed, disallowed, unavailable | `processUrl` after `isAllowed` |
| `crawler.cooldown.capped` | Counter | `cooldownMs` when the robots.txt delay exceeds the max |
| `crawler.release.fenced` | Counter | `releaseSlot` when RELEASE returns false (hold expired before release) |
| `crawler.claim.lateness` | Timer | CLAIM script also returns `now - score` of the claimed host: how long a ready host waited for a free worker. High = add workers; near 0 = hosts are the bottleneck |
| `crawler.workers.busy` | Gauge (AtomicInteger) | +1 when a worker gets `Claim.Url`, -1 in `finally` |
| `crawler.workers.configured` | Gauge | `config.workers` |
| `crawler.worker.errors` | Counter, tag exception = simple class name or other | `runWorker` catch block |
| `crawler.retry.result` | Counter, tag result = requeued, dead_lettered, not_found | `recoverFailedUrl` |
| `crawler.leftovers.recovered` | Counter | `recoverLeftovers` |
| `crawler.drain.returned` | Counter | shutdown drain |
| `crawler.heartbeat.failures` | Counter | `runHeartbeat` catch |
| `crawler.reaper.pass.duration` | Timer | one `reapOnce` |
| `crawler.reaper.dead_instances` | Counter | lists skipped vs reaped: count each dead instance found |
| `crawler.legacy.migrated` | Counter, tag result = moved, dead | startup migration and every reaper pass |
| `crawler.redis.script.duration` | Timer, tag script = enqueue, claim, release, ack, retry, reap, drain, migrate | inside `Jedis.run` (pass the name in `LuaScript`); time EVALSHA incl. the NOSCRIPT fallback |
| `crawler.redis.script.errors` | Counter, tag script | same place |
| `crawler.dead.size` | Gauge | `LLEN crawler:dead` |
| `crawler.claimed` | Gauge | value of the claimed counter key |
| `crawler.instance.info` | Gauge = 1, tag version (from build) | once at startup. Put the instanceId in a log line, not a tag |

Remove or fix anything that no longer happens after the frontier change (e.g. a rate-limit requeue
counter, a legacy queue-length gauge).

## 2. Shared infrastructure meters (both processes)
- HikariCP: `DatabaseFactory.init(..., meterRegistry)` sets
  `metricsTrackerFactory = MicrometerMetricsTrackerFactory(registry)` (gives `hikaricp_connections_*`
  including pending and acquire time). Name the pool `crawler-db` or `api-db`.
- Jedis pool: gauges `redis.pool.active`, `redis.pool.idle`, `redis.pool.waiters` from
  `JedisPool.numActive/numIdle/numWaiters`, registered by `RedisClient` when given a registry.
- JVM, GC, threads, CPU, uptime in BOTH processes (turn them on in the API).
- `createMeterRegistry` histogram filter: also enable histograms for DistributionSummary meters with
  our prefixes (byte buckets: 1 KB to 10 MB), not only timers.

## 3. API: add or change
- `search.db.query` currently times count + hits together. Split into `search.db.count` and
  `search.db.hits` (both tag terms), so we can see whether `count(*)` dominates on common words.
- `search.results.empty` Counter (zero matches).
- `api.seeds.result` Counter, tag result = new, duplicate (from `EnqueueResult`).
- `api.errors` Counter, tag code = the ErrorResponse code (validation_failed, invalid_parameter,
  bad_request, unsupported_media_type, internal_error, not_found, method_not_allowed), in StatusPages.
- `api.stats.duration` Timer around `StatsRepository.stats()` (`count(*)` on pages gets slow at scale).
- Fill in the empty `SearchMetricsTest`.

## 4. GET /api/v1/stats: make it reflect the frontier
Extend `StatsResponse` (keep existing fields, add new ones; update API tests and fakes):
`pagesIndexed`, `frontierSize`, `visitedUrls`, `hostsTracked`, `hostsHeld`, `claimed`,
`deadLettered` (LLEN crawler:dead), `inflight` (sum over processing lists via one SCAN pass),
`liveInstances` (SCAN `instance:*:alive`), and `topHosts`: up to 10 hosts with the most queued URLs
(LLEN of each tracked host's frontier, pipelined; skip if more than 1,000 hosts are tracked and say
so with `topHostsTruncated: true`). Put the Redis reads in `RedisClient` functions in `:core`.

## 5. Prometheus and Grafana as code (in `monitoring/`)
- Scrape: API on 8080; crawlers on 8081, 8082, 8083 (one per instance via METRICS_PORT; document it).
  Add `redis_exporter` (oliver006/redis_exporter) and `postgres-exporter`
  (prometheuscommunity/postgres-exporter) to the compose file and scrape them.
  Pin image versions (no `latest`).
- Provision dashboards from JSON files (`grafana/provisioning/dashboards/` with a provider YAML):
  1. **Crawler overview**: pages/s by outcome; claim results stacked (url/wait/empty/cap); workers busy
     vs configured; claim lateness p95; p95 of fetch, parse, index and slot on one panel; frontier size,
     hosts tracked/held; enqueue new vs duplicate vs out_of_scope; robots lookups by source;
     dead-lettered, reaper requeued, release fenced, worker errors; Redis script p95 by script.
  2. **Search API**: requests/s and p50/p95/p99 by route and status; search.db.count vs hits p95 by
     terms; empty-result rate; api.errors by code.
  3. **Infrastructure**: Hikari active/pending/acquire p95 per pool; Jedis pool active/waiters; JVM
     heap and GC pause; Redis memory and ops/s; Postgres connections and DB size.
  Every panel uses `rate()`/`increase()` for counters and `histogram_quantile()` over `_bucket` series.
  Add an `instance` template variable.
- Optional rules file `prometheus/alerts.yml` (rules only, no Alertmanager): dead letters increasing,
  `claim.result{result="url"}` rate is 0 for 5m while frontier size > 0, index errors > 0,
  heartbeat failures > 0, Hikari pending > 0 for 1m, release fenced > 0.

## How to work
1. Plan mode first: list every meter you will add or change, the file and line where it is recorded,
   and the dashboards' panels. Wait for my OK.
2. Tests: unit tests with `SimpleMeterRegistry` for each metrics class (each record method moves the
   right meter, tags stay within the allowed values); one test that boots each process's registry and
   asserts every expected meter name appears in `scrape()`; API tests for the new stats fields.
3. Implement; `./gradlew test` for all modules; `docker compose config` to validate the compose file.
4. Give me a 10-minute manual check: start the stack, 2 crawler instances, the API and a k6 run, and
   tell me which panel to look at to answer each of: are workers or hosts the bottleneck? is search
   slow because of count(*)? is any URL being dead-lettered? is the DB pool saturated?
5. Small commits: crawler meters, shared infra meters, API meters, stats endpoint, Prometheus/exporters,
   dashboards, alerts, README "Observability" section (what each dashboard answers).
