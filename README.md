# Asynchronous Kotlin Web Crawler

A high-performance, asynchronous web crawler built with Kotlin Coroutines for efficient, concurrent data extraction. It leverages Redis for distributed job queuing, state management, and polite domain-specific rate-limiting driven by a custom `robots.txt` parser. Cleaned HTML content is processed using Jsoup and persisted into a PostgreSQL database, utilizing `tsvector` data types and GIN indexing to enable robust, native full-text search capabilities across all crawled web pages.

## Key Features

*   **Massively Concurrent:** Utilizes Kotlin Coroutines (`Dispatchers.IO` and `Dispatchers.Default`) to run lightweight workers, maximizing network throughput without thread-blocking.
*   **Polite & Compliant:** A per-host frontier in Redis guarantees at most one request in flight per host and at least the `Crawl-delay` (clamped to `MIN_CRAWL_DELAY_MS`..`MAX_CRAWL_DELAY_MS`) between the end of one request and the start of the next. A custom `robots.txt` parser (cached in-process and in Redis) is consulted inside the host's slot before each page.
*   **Many Domains at Once:** Workers claim *hosts* that are ready, so throughput scales with the number of hosts instead of being stuck at one page per crawl delay. No worker ever picks up work it is not allowed to do, so nothing busy-spins.
*   **Distributed & Crash-Safe:** All state lives in Redis and every state change is one atomic Lua script, so any number of crawler instances can run together. Each claimed URL sits in its worker's processing list until it is fully handled; heartbeats, a reaper and a dead-letter list guarantee no URL is lost when a process dies (at-least-once).
*   **Native Full-Text Search:** Bypasses basic `LIKE` queries by leveraging PostgreSQL's `tsvector` and `tsquery`. Automatically weights titles over body content (`setweight`) and queries against a fast GIN index.
*   **Automated Migrations:** Uses Flyway to manage database schemas, ensuring the database is always in the correct state before the crawler starts.

## Tech Stack

*   **Language:** Kotlin (JVM 24)
*   **HTML Parsing:** Jsoup
*   **Caching & Queuing:** Redis (Jedis pool)
*   **Database:** PostgreSQL
*   **ORM & Migrations:** JetBrains Exposed (JDBC), Flyway, Hikari

## Prerequisites

Before running the crawler, ensure you have the following services running locally:

1.  **Redis:** Running on `localhost:6379`
2.  **PostgreSQL:** Running on `localhost:5432`
    *   Database Name: `crawler`
    *   Username: `postgres`
    *   Password: `postgres`
*    **These are hardcoded into some of the places and will eventually be changed**

## Getting Started

1.  **Clone the repository:**
    ```bash
    git clone <repository-url>
    cd WebCrawler
    ```

2.  **Build the project:**
    ```bash
    ./gradlew build
    ```

3.  **Run the crawler:**
    The application entry point is `org.example.MainKt` in the `:crawler` module. Flyway will automatically run the initial migration (`V1__create_pages.sql`) to set up the `pages` table and GIN index.
    ```bash
    ./gradlew :crawler:run
    ```

## Modules

| Module     | What it contains |
|------------|------------------|
| `:core`    | `Config`, robots.txt models/parser, `RedisClient`, `DatabaseFactory` (Hikari + Flyway + Exposed), `PageRepository`, SQL migrations |
| `:crawler` | The crawler process: `Main.kt` (workers), `RobotsTxtService`, HTML fetching/parsing. Depends on `:core` |
| `:api`     | Ktor (Netty) HTTP server, run as a separate process. Reads pages from Postgres, pushes seeds to Redis. Depends on `:core` |

## HTTP API

```bash
DB_PASSWORD=postgres ./gradlew :api:run      # listens on 0.0.0.0:8080
```

Env vars: `API_HOST` (0.0.0.0), `API_PORT` (8080), `DB_POOL_SIZE` (10), plus the crawler's `DB_URL`, `DB_USER`, `DB_PASSWORD` (required), `REDIS_HOST`, `REDIS_PORT`.

| Method | Path | Description |
|--------|------|-------------|
| GET  | `/health` | `{"status":"UP"}`; doesn't touch the DB |
| GET  | `/api/v1/search?q=love&limit=10&offset=0` | Postgres full-text search (`plainto_tsquery`, ranked, with highlighted snippet). `limit` 1–100, default 10 |
| GET  | `/api/v1/stats` | `pagesIndexed`, `visitedUrls`, `frontierSize` (URLs waiting across all host frontiers; `queueLength` is the same number, kept for old clients), `hostsTracked`, `hostsHeld`, `claimed`, `deadLettered`, `inflight`, `liveInstances`, `topHosts` (up to 10 hosts with the most queued URLs; `topHostsTruncated: true` when more than 1,000 hosts are tracked and the list was skipped) |
| POST | `/api/v1/seeds` | Body `{"urls":["https://..."]}` (1–100 http(s) URLs). Adds their hosts to the crawl scope and enqueues them; returns **202** with `accepted` / `alreadySeen` |

Every error is JSON: `{"error":"validation_failed","message":"...","details":["..."]}`.

## About the crawler

If you found `FaisalCrawler` in your server logs, this section is for you.

**What it crawls.** It starts from a short list of seed URLs and follows links only within those seed hosts. It fetches HTML pages, plus `robots.txt` once per host. It does not submit forms, run JavaScript, or try to get past logins.

**How it behaves.**
* It obeys `robots.txt`. It uses the group that names `FaisalCrawler` (case-insensitive), or the `*` group when none does.
* It honours `Crawl-delay`. Between two requests to the same host it waits at least 500 ms, or longer if your `Crawl-delay` asks for more.
* It sends one request per host at a time, never several in parallel.
* Every request carries the User-Agent `FaisalCrawler/1.0 (+https://github.com/faisalgoldengit/WebCrawler#about-the-crawler)`.

**How to block it.** Add this to your `robots.txt`:

```
User-agent: FaisalCrawler
Disallow: /
```

The crawler re-reads `robots.txt` at least once a day, so a change takes effect within 24 hours.

**Contact:** CONTACT_EMAIL_HERE

## Configuration (crawler)

All settings are environment variables, validated at startup (a bad value stops the process with a clear message).

| Variable | Default | Meaning |
|---|---|---|
| `SEED_URLS` | `SEED_URL`, else `https://quotes.toscrape.com/` | Comma-separated start URLs. Their hosts are the crawl scope; links to other hosts are ignored. |
| `WORKERS` | 100 | Worker coroutines per instance |
| `MAX_PAGES` | 5000 | URLs claimed across all instances before workers stop (`crawler:claimed`) |
| `MIN_CRAWL_DELAY_MS` / `MAX_CRAWL_DELAY_MS` | 500 / 30000 | Gap between two requests to a host when robots.txt sets none / cap on a robots.txt `Crawl-delay` |
| `REQUEST_TIMEOUT_MS` | 15000 | HTTP request timeout |
| `DOMAIN_HOLD_MS` | 2 × timeout + 5000 | How long a claim holds its host if the worker never releases it (crash) |
| `CLAIM_MAX_WAIT_MS` | 1000 | Longest sleep between two claims |
| `IDLE_EXIT_MS` | 60000 | A worker stops after this long with nothing at all to crawl |
| `HEARTBEAT_TTL_MS` / `HEARTBEAT_INTERVAL_MS` | 30000 / 10000 | Instance liveness |
| `REAPER_INTERVAL_MS` | 30000 | How often each instance looks for dead instances' URLs |
| `MAX_ATTEMPTS` | 3 | Recoveries before a URL goes to `crawler:dead` |
| `INSTANCE_ID` | `<hostname>-<pid>-<random>` | Owner of this instance's processing lists |
| `USER_AGENT` | `FaisalCrawler/1.0 (+https://github.com/faisalgoldengit/WebCrawler#about-the-crawler)` | Sent on every request; must look like `Name/version (+http...)`. Its product token (`FaisalCrawler`) is matched against robots.txt groups |
| `METRICS_PORT` | 8081 | Prometheus `/metrics`. Give each instance on one machine its own port: Prometheus scrapes 8081, 8082 and 8083 |

## Observability

Both processes expose Prometheus metrics: the API at `:8080/metrics`, each crawler at `:METRICS_PORT/metrics`. Both include JVM, GC, thread, CPU, HikariCP (`pool` = `crawler-db` / `api-db`) and Jedis pool meters. The rules every meter follows are in the comment at the top of each metrics class (`CrawlerMetrics`, `SearchMetrics`, `ApiMetrics`, `RedisMetrics`). In short: tags come from small fixed sets, never a URL, host or query.

Start Prometheus, Grafana, `redis_exporter` and `postgres-exporter` (they expect Redis and Postgres on your machine; see the variables at the top of the compose file):

```bash
cd monitoring && cp .env.example .env   # first time: set GRAFANA_ADMIN_PASSWORD in .env (git-ignored)
docker compose up -d
# Grafana http://localhost:3000 (user admin, folder "WebCrawler"), Prometheus http://localhost:9090
METRICS_PORT=8081 ./gradlew :crawler:run     # second instance, in another terminal: METRICS_PORT=8082
DB_PASSWORD=postgres ./gradlew :api:run
k6 run -e RATE=50 -e DURATION=5m loadtest/search-test.js
```

| Dashboard | Answers |
|---|---|
| **Crawler overview** | Is every instance being scraped (`up`)? Is the crawl progressing (pages/s by outcome, fetch error rate, frontier size)? Are **workers or hosts the bottleneck**? Compare *Workers busy vs configured* with *Claim lateness*: busy ≈ configured and high lateness means add workers; idle workers, mostly `wait` claims and lateness ≈ 0 mean the hosts' crawl delays are the limit. Where does a URL's time go (fetch / parse / index / slot p50/p95/p99)? Is anything failing (dead-lettered, reaper requeued, release fenced, worker errors)? Is Redis slow (script p95)? |
| **Search API** | Traffic and p50/p95/p99 latency by route and status. Is search slow **because of `count(*)`** (`search.db.count` vs `search.db.hits` p95 by number of terms)? How many searches find nothing? Which error codes are returned? |
| **Infrastructure** | Is a **DB pool saturated** (Hikari pending > 0, acquire p95)? Redis connection waiters, JVM heap and GC pauses per process, Redis memory and ops/s, Postgres connections and database size. |

### Grafana

Grafana runs in the same compose file as Prometheus and listens on `127.0.0.1:3000` only. Everything is provisioned from files, so there is nothing to click:

*   `monitoring/grafana/provisioning/datasources/prometheus.yml`: the Prometheus data source (default, uid `prometheus`, URL `http://prometheus:9090`). Every dashboard panel refers to it by that uid.
*   `monitoring/grafana/provisioning/dashboards/*.json`: the dashboards. `crawler-overview.json` is the crawler dashboard, with rows for Instances (`up` per scrape target), Throughput, Latency (p50/p95/p99), Workers and frontier, Errors and recovery, robots.txt, and Process. Edit the JSON files, not the UI: Grafana re-reads them every 30 s and does not save UI changes to provisioned dashboards.
*   `GRAFANA_ADMIN_PASSWORD` in `monitoring/.env` only applies when Grafana creates its database (first start). To change it later: `docker exec grafana grafana cli admin reset-admin-password <new>`.

`monitoring/prometheus/alerts.yml` defines alerts (visible at http://localhost:9090/alerts; there is no Alertmanager). They cover URLs being dead-lettered, no URL claimed for 5 minutes while the frontier has work (and the page cap is not the reason), index errors, heartbeat failures, Hikari connections pending for over a minute, and fenced releases.

## Architecture Overview

```
seed / link --ENQUEUE--> crawler:frontier:<host> (LIST)    crawler:domains:ready (ZSET host -> ready-at ms)
                                     |                                  |
                worker --CLAIM------>+-- lowest ready host, oldest URL -+--> crawler:processing:<worker> "host\turl"
                   |                                                         host held until now + DOMAIN_HOLD_MS
                   +-- robots.txt + page fetch (inside the host's slot)
                   +--RELEASE--> host ready again at now + crawl delay
                   +-- parse, save to Postgres, ENQUEUE links
                   +--ACK------> URL leaves the processing list
```

1.  **ENQUEUE** (one Lua script per page's links or per seed batch): out-of-scope hosts are skipped and not marked visited; `SADD visited:urls` dedups; new URLs are pushed onto their host's frontier and the host is added to `crawler:domains:ready` with `ZADD NX`, so a held or cooling-down host keeps its future score.
2.  **CLAIM**: takes the ready host with the lowest score (fair round-robin), pops its oldest URL into the worker's processing list, and holds the host by moving its score to `now + DOMAIN_HOLD_MS` and recording the holder. If no host is ready it returns how long to wait (or `EMPTY`/`CAP`). A ready host with an empty frontier is dropped here, and only here.
3.  **RELEASE**: right after the network part (not after parsing or saving), in a `finally`, so it runs exactly once per claim. The host's score becomes `now + crawl delay` (0 if the slot made no request to the host). Only the recorded holder may release (fencing).
4.  **ACK / RETRY / REAP / DRAIN**: a URL leaves its processing list only when it is done (ACK). An unexpected exception puts it back in its frontier and counts an attempt (RETRY); a dead instance's URLs are recovered by any instance's reaper (REAP, attempts counted); a graceful shutdown gives them back without counting (DRAIN). Past `MAX_ATTEMPTS` a URL goes to `crawler:dead`.

All timestamps come from Redis `TIME`, so instances never compare JVM clocks. The scripts touch keys they compute themselves, so they work on a single Redis (or primary + replicas) but **not on Redis Cluster**.

## Accepted trade-offs

*   **At-least-once:** a URL can be crawled twice after a crash or a missed heartbeat. Saves are upserts on the unique `url` column, so this is harmless.
*   **Redirects** are followed by the HTTP client, so a redirect to another host is fetched inside the original host's slot, outside the target host's politeness.
*   **Politeness is per host name**, not per IP or registered domain (`www.x.com` and `x.com` are separate hosts).
*   **robots.txt and the first page** of a host are fetched back to back in the same slot.
*   **Unbounded growth:** `visited:urls` and the frontier lists are never trimmed.

## Future Enhancements

*   **Redirects through the frontier:** stop following redirects in the client and ENQUEUE the `Location` target instead, so every request to every host goes through that host's slot.
*   **Dockerization:** Add a `docker-compose.yml` to spin up the required PostgreSQL and Redis instances automatically, ensuring a frictionless setup for new contributors.
*   **Bounded state:** expire or compact `visited:urls` (e.g. a Bloom filter) and cap per-host frontier lengths.
*   **Advanced URL Normalization:** sort query parameters, normalise trailing slashes and strip tracking parameters to catch more duplicate pages.
