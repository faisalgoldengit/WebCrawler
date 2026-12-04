#!/usr/bin/env bash
# Chaos test for the per-host frontier: two crawler instances (WORKERS=10) crawl quotes.toscrape.com and
# books.toscrape.com; one is killed with kill -9 mid-crawl. Checks that every URL it held comes back (frontier /
# another worker / crawled / dead-lettered) once its heartbeat expires, and that every host it held becomes
# claimable again once DOMAIN_HOLD_MS has passed.
#
# Uses throwaway Redis + Postgres containers on non-default ports, so your real data is never touched.
# Works in Git Bash on Windows (taskkill /F = TerminateProcess, no shutdown hooks) and on Linux/macOS (kill -9).
#
#   ./scripts/chaos-kill9.sh            # build, run, verify, clean up
#   KEEP=1 ./scripts/chaos-kill9.sh     # leave containers + chaos-a running afterwards
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash would otherwise rewrite "a:b:c" key names as Windows path lists
cd "$(dirname "$0")/.."

REDIS_PORT=6390
PG_PORT=5440
TTL_MS=6000            # short heartbeat so the test doesn't wait 30 s
INTERVAL_MS=2000
REAPER_MS=3000
TIMEOUT_MS=5000
HOLD_MS=12000          # DOMAIN_HOLD_MS (must be > REQUEST_TIMEOUT_MS)
R() { docker exec chaos-redis redis-cli "$@"; }
PSQL() { docker exec chaos-pg psql -U postgres -d crawler -tAc "$1"; }
redis_now_ms() { R eval "local t = redis.call('TIME') return t[1] * 1000 + math.floor(t[2] / 1000)" 0; }

cleanup() {
  [[ -n "${KEEP:-}" ]] && return
  for id in chaos-a chaos-b; do kill_instance "$id" 2>/dev/null || true; done
  docker rm -f chaos-redis chaos-pg >/dev/null 2>&1 || true
}
pid_of() { jps -v | grep -- "-Dchaos.id=$1" | cut -d' ' -f1; }
kill_instance() {
  local pid; pid=$(pid_of "$1"); [[ -n "$pid" ]] || return 0
  if command -v taskkill >/dev/null; then taskkill /F /PID "$pid" >/dev/null; else kill -9 "$pid"; fi
}
trap cleanup EXIT

echo "== build"
./gradlew -q :crawler:installDist

echo "== start Redis :$REDIS_PORT and Postgres :$PG_PORT"
docker rm -f chaos-redis chaos-pg >/dev/null 2>&1 || true
docker run -d --name chaos-redis -p $REDIS_PORT:6379 redis:7-alpine >/dev/null
docker run -d --name chaos-pg -p $PG_PORT:5432 -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=crawler postgres:16-alpine >/dev/null
until R ping 2>/dev/null | grep -q PONG; do sleep 1; done
until docker exec chaos-pg pg_isready -U postgres -d crawler >/dev/null 2>&1; do sleep 1; done
sleep 2

start_instance() {   # $1 = instance id, $2 = metrics port
  INSTANCE_ID=$1 METRICS_PORT=$2 WORKERS=10 MAX_PAGES=100000 \
  SEED_URLS="https://quotes.toscrape.com/,https://books.toscrape.com/" \
  REDIS_PORT=$REDIS_PORT DB_URL="jdbc:postgresql://localhost:$PG_PORT/crawler" \
  HEARTBEAT_TTL_MS=$TTL_MS HEARTBEAT_INTERVAL_MS=$INTERVAL_MS REAPER_INTERVAL_MS=$REAPER_MS \
  REQUEST_TIMEOUT_MS=$TIMEOUT_MS DOMAIN_HOLD_MS=$HOLD_MS \
  JAVA_OPTS="-Dchaos.id=$1" \
    ./crawler/build/install/crawler/bin/crawler > "build/$1.log" 2>&1 &
}
mkdir -p build
echo "== start instances chaos-a (metrics :8091) and chaos-b (metrics :8092); logs in build/chaos-*.log"
start_instance chaos-a 8091
start_instance chaos-b 8092

show_state() {
  echo "   ready (host -> ms until claimable; negative = claimable now):"
  local now; now=$(redis_now_ms)
  R zrange crawler:domains:ready 0 -1 withscores | paste - - | while read -r host score; do
    printf '     %-24s %7d\n' "$host" "$(( ${score%.*} - now ))"
  done
  echo "   holder: $(R hgetall crawler:domains:holder | paste -sd' ')"
  echo "   frontier.size=$(R get crawler:frontier:size)  claimed=$(R get crawler:claimed)  visited=$(R scard visited:urls)  dead=$(R llen crawler:dead)"
}

echo "== wait until a chaos-b worker holds a host"
for _ in $(seq 1 120); do
  R hgetall crawler:domains:holder | grep -q '^chaos-b:' && break; sleep 0.5
done
show_state

echo "== kill -9 chaos-b"
kill_instance chaos-b
HELD=$(for k in $(R --scan --pattern 'crawler:processing:chaos-b:*'); do R lrange "$k" 0 -1; done | sort -u)
HELD_HOSTS=$(R hgetall crawler:domains:holder | paste - - | awk -F'\t' '$2 ~ /^chaos-b:/ {print $1}' | sort -u)
[[ -n "$HELD$HELD_HOSTS" ]] || { echo "chaos-b happened to hold nothing at the instant it died; rerun"; exit 2; }
echo "   payloads in chaos-b's processing lists (host<TAB>url):"; sed 's/^/     /' <<< "${HELD:-<none>}"
echo "   hosts held by a chaos-b worker: ${HELD_HOSTS:-<none>}"
show_state

echo "== wait for the heartbeat to expire (${TTL_MS} ms) and a reaper pass (${REAPER_MS} ms)"
for _ in $(seq 1 30); do
  [[ -z "$(R --scan --pattern 'crawler:processing:chaos-b:*')" ]] && break; sleep 1
done
echo "   heartbeat present: $(R exists instance:chaos-b:alive)   chaos-b lists left: $(R --scan --pattern 'crawler:processing:chaos-b:*' | wc -l)"
grep -h "reaper recovered" build/chaos-a.log | tail -1 | sed 's/^/   chaos-a: /' || true

echo "== wait for DOMAIN_HOLD_MS (${HOLD_MS} ms) so chaos-b's holds expire"
sleep $(( HOLD_MS / 1000 + 2 ))
show_state

echo "== verify (chaos-a keeps crawling meanwhile, so a recovered URL may already be crawled)"
fail=0
while IFS=$'\t' read -r host url; do
  [[ -z "${url:-}" ]] && continue
  where=""
  [[ "$(R lpos "crawler:frontier:$host" "$url")" =~ ^[0-9]+$ ]] && where="frontier"
  for k in $(R --scan --pattern 'crawler:processing:*'); do
    [[ "$(R lpos "$k" "$host"$'\t'"$url")" =~ ^[0-9]+$ ]] && where="${where:+$where,}$k"
  done
  [[ "$(R lpos crawler:dead "$url")" =~ ^[0-9]+$ ]] && where="${where:+$where,}dead"
  [[ "$(PSQL "select count(*) from pages where url = '${url//\'/\'\'}'")" -gt 0 ]] && where="${where:+$where,}pages"
  printf '   %-55s attempts=%-2s -> %s\n' "$url" "$(R hget crawler:attempts "$url")" "${where:-LOST}"
  [[ -n "$where" ]] || fail=1
done <<< "$HELD"

for host in $HELD_HOSTS; do
  holder=$(R hget crawler:domains:holder "$host")
  if [[ "$holder" == chaos-b:* ]]; then echo "   $host is still held by dead $holder"; fail=1
  else echo "   $host no longer held by chaos-b (holder now: ${holder:-none})"; fi
done

if [[ $fail == 0 ]]; then echo "PASS: nothing lost, chaos-b's hosts are claimable again"; else echo "FAIL"; exit 1; fi
