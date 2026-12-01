#!/usr/bin/env bash
#
# USOM address feed sync engine (id-ordered capture, mirror-exact output).
#
# Why the record id, not offsets and not dates:
#   * The feed is ordered by the record id, which is unique and assigned in
#     insertion order. With descending id pagination a newly inserted record can
#     only push an unseen record to a later page (a repeat, removed by
#     de-duplicating on the id); it can never push it past a page that is still
#     to be read. No cursor arithmetic is involved at all.
#   * The publication date is NOT a usable cursor: dates are far out of order
#     relative to ids (one page mixes 2015 and 2026 dates), so a date window can
#     permanently skip records. Measured: date-window capture enumerated 491,849
#     of 492,319 ids while descending pages reach all of them.
#   * Every page is verified: the API must return exactly
#     min(totalCount, per-page, records left on that page). A short page is
#     retried and can never be accepted silently (measured: one such page used to
#     drop 466 records unnoticed).
#
# Completeness proof for the full sync:
#   The number of distinct ids must cover the API's own totalCount before raw.txt
#   is replaced, and the enumeration is retried up to three times. A partial or
#   flaky enumeration fails loudly and leaves the published list as is.
#
# Failure policy:
#   * The API not answering at all (DNS, connect, timeout, TLS, 429, 5xx) is an
#     upstream outage, not a data problem. Nothing is published, the watermark is
#     unchanged, so the next scheduled run simply retries from the same point.
#   * A single outage is tolerated: the run stays green with a warning annotation
#     and only increments `upstream_failures` in the state file. From the
#     ALERT_AFTER_FAILURES-th consecutive outage the published list is genuinely
#     going stale, so the run fails and GitHub's own failure notification is what
#     reaches the maintainer. Any success resets the counter.
#   * Everything this script can be blamed for stays red immediately: an
#     inconsistent page, a short enumeration, an unexpected HTTP answer or body, a
#     broken raw/ubo mismatch and a rejected push.
#
# Usage: sync.sh <incremental|full>
#   incremental  add records inserted after the stored last_id
#   full         rebuild raw.txt as an exact mirror of the API
#
# Environment: PER_PAGE (default 9999), DRY_RUN=1 to skip publishing.
#
set -euo pipefail

MODE="${1:-incremental}"
API_URL="${API_URL:-https://siberguvenlik.gov.tr/api/address/index}"
PER_PAGE="${PER_PAGE:-9999}"            # documented API maximum
REQUEST_DELAY="${REQUEST_DELAY:-0.3}"   # politeness delay between API calls
MAX_REQUESTS=2000                       # hard stop against pathological loops
MAX_INCREMENTAL_PAGES=20                # catch-up cap for a long outage
MAX_PUSH_ATTEMPTS=5
MAX_ENUM_ATTEMPTS=3
PAGE_ATTEMPTS=3
FETCH_ATTEMPTS="${FETCH_ATTEMPTS:-3}"   # tries per API request before giving up
CONNECT_TIMEOUT=10                      # seconds allowed for the TCP/TLS handshake
FETCH_MAX_TIME="${FETCH_MAX_TIME:-60}"  # seconds allowed for one whole request
ALERT_AFTER_FAILURES="${ALERT_AFTER_FAILURES:-2}"  # consecutive outages that turn the run red
REMOVAL_TOLERANCE=25
MIN_PLAUSIBLE_URLS=1000

RAW="raw.txt"
UBO="ubo.txt"
# Kept outside the repository root: the root holds only the two published files.
STATE=".github/state.json"

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

log() { printf '[%s] %s\n' "$MODE" "$*"; }

# Persist the outage counter in the state file and publish it. This is the only
# thing written by a run that could not reach the API, so it is small and best
# effort: a failed push only makes the alert one run late, it never touches the
# published lists.
publish_state() { # $1 = new counter value
  local n="$1" next="$WORK/state.next"
  [ -f "$STATE" ] || return 0
  jq --argjson n "$n" '.upstream_failures = $n' "$STATE" > "$next" 2>/dev/null || return 0
  mv "$next" "$STATE"
  git add "$STATE" 2>/dev/null || return 0
  if git diff --cached --quiet; then return 0; fi
  if git commit -q -m "chore(state): consecutive upstream outages ${n}" \
     && git push -q origin HEAD:main 2>/dev/null; then
    log "state: consecutive outages recorded as ${n}"
  else
    log "WARN: could not publish the outage counter; the alert may be one run late"
  fi
}

# The API answered nothing at all. Nothing was published and the watermark is
# unchanged, so one outage is tolerated as a warning; reaching the configured
# number of consecutive outages fails the run, which is what triggers GitHub's
# failure notification.
upstream_down() {
  local prev=0 failures
  if [ -f "$STATE" ]; then
    prev="$(jq -r '.upstream_failures // 0' "$STATE" 2>/dev/null || echo 0)"
    case "$prev" in '' | *[!0-9]*) prev=0 ;; esac
  fi
  failures=$((prev + 1))

  log "WARN: the API never answered; nothing published, the published list is unchanged"
  if [ -n "${GITHUB_ACTIONS:-}" ]; then
    printf '::warning title=USOM API unreachable::No answer. Nothing was published; the published list is unchanged (outage %s of %s).\n' \
      "$failures" "$ALERT_AFTER_FAILURES"
  fi
  publish_state "$failures"

  if [ "$failures" -lt "$ALERT_AFTER_FAILURES" ]; then
    log "WARN: outage ${failures}/${ALERT_AFTER_FAILURES}; tolerated, the next run retries"
    exit 0
  fi
  log "ERROR: ${failures} consecutive outages; the published list is going stale"
  exit 1
}

# Flag a manual full reconciliation (mirror rebuild).
flag_reconcile() {
  NEED_FULL=1
  log "notice: $* -- run the manual Full Sync workflow to reconcile removed or corrected records"
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    printf 'reconcile=true\n' >> "$GITHUB_OUTPUT"
  fi
}

REQUEST_COUNT=0
API_TOTAL=0
WIN_COUNT=0
REQ_SIZE="$PER_PAGE"

# Fetch one API URL into $WORK/body.json, counting it against the request budget.
# A transport failure or a 429/5xx answer is retried with backoff; when the API
# still does not answer the outage is handed to upstream_down(), which decides
# between a tolerated warning and a failing run. Any other answer is a real
# fault and stays a hard failure.
fetch() {
  local url="$1" code rc attempt=1
  while :; do
    REQUEST_COUNT=$((REQUEST_COUNT + 1))
    if [ "$REQUEST_COUNT" -gt "$MAX_REQUESTS" ]; then
      log "ERROR: request budget (${MAX_REQUESTS}) exhausted"
      exit 1
    fi
    rc=0
    code="$(curl -sS --connect-timeout "$CONNECT_TIMEOUT" --max-time "$FETCH_MAX_TIME" \
                 -A "usom-sync/1.0" -o "$WORK/body.json" -w '%{http_code}' "$url")" || rc=$?
    if [ "$rc" -eq 0 ] && [ "$code" = "200" ]; then return 0; fi
    if [ "$rc" -eq 0 ]; then
      case "$code" in
        429|5??) ;;
        *) log "ERROR: the API answered HTTP ${code}"; exit 1 ;;
      esac
    fi
    if [ "$attempt" -ge "$FETCH_ATTEMPTS" ]; then
      log "WARN: no answer after ${attempt} attempts (curl exit ${rc}, http ${code:-none})"
      upstream_down
    fi
    log "WARN: fetch failed (curl exit ${rc}, http ${code:-none}); retry ${attempt}/${FETCH_ATTEMPTS} in $((attempt * 15))s"
    sleep $((attempt * 15))
    attempt=$((attempt + 1))
  done
}

# Fetch one page ordered by descending id. Verified before being accepted.
# $2 is the page size for this request; it defaults to the API maximum.
probe() {
  local page="$1" json expect remaining attempt
  REQ_SIZE="${2:-$PER_PAGE}"
  attempt=1
  while :; do
    fetch "${API_URL}?per-page=${REQ_SIZE}&page=${page}&sort=-id"
    json="$(< "$WORK/body.json")"
    jq -e '.models' <<<"$json" >/dev/null
    API_TOTAL="$(jq -r '.totalCount' <<<"$json")"
    WIN_COUNT="$(jq -r '.count' <<<"$json")"

    remaining=$(( API_TOTAL - (page - 1) * REQ_SIZE ))
    expect="$REQ_SIZE"
    if [ "$remaining" -lt "$REQ_SIZE" ]; then expect="$remaining"; fi
    if [ "$expect" -lt 0 ]; then expect=0; fi

    if [ "$WIN_COUNT" -eq "$expect" ]; then break; fi
    if [ "$attempt" -ge "$PAGE_ATTEMPTS" ]; then
      log "ERROR: inconsistent page ${page}: got ${WIN_COUNT}, expected ${expect} of ${API_TOTAL}"
      return 1
    fi
    log "inconsistent page ${page} (got ${WIN_COUNT}, expected ${expect}); retrying"
    attempt=$((attempt + 1))
    sleep $((attempt * 2))
  done

  jq -r '.models[] | [.id, .date, .url] | @tsv' <<<"$json" > "$WORK/win.tsv"
  sleep "$REQUEST_DELAY"
}

# Read the feed size and the newest record id. One tiny request: the newest id
# is what lets the incremental run size its first page instead of always asking
# for the API maximum.
global_total() {
  local json
  fetch "${API_URL}?per-page=1&page=1&sort=-id"
  json="$(< "$WORK/body.json")"
  jq -e '.models' <<<"$json" >/dev/null
  GLOBAL_TOTAL="$(jq -r '.totalCount' <<<"$json")"
  NEWEST_ID="$(jq -r '.models[0].id // 0' <<<"$json")"
}

append_page() {
  cat "$WORK/win.tsv" >> "$WORK/records.tsv"
  SEEN=$((SEEN + WIN_COUNT))
}

# Walk descending pages. stop_id > 0 stops once the page reaches records that
# were already published; stop_id == 0 walks to the end of the feed.
# $2 is the first page size. When a full page turns out to be entirely newer than
# the watermark the estimate was too small, so the page size is doubled (up to
# the API maximum) and the same page is requested again.
enumerate() {
  local stop_id="$1" size="${2:-$PER_PAGE}" page=1 min_id limit
  : > "$WORK/records.tsv"
  SEEN=0
  limit="$MAX_REQUESTS"
  if [ "$MODE" = "incremental" ]; then limit="$MAX_INCREMENTAL_PAGES"; fi

  while :; do
    probe "$page" "$size"
    append_page

    if [ "$stop_id" -gt 0 ]; then
      # awk instead of "sort | head -1": with pipefail, a downstream early exit
      # makes sort die on EPIPE and would abort the whole run.
      min_id="$(awk -F'\t' 'NR == 1 { m = $1 } { if ($1 + 0 < m + 0) m = $1 } END { print m }' "$WORK/win.tsv")"
      if [ -n "$min_id" ] && [ "$min_id" -le "$stop_id" ]; then
        log "page ${page}: reached previously published ids (min id ${min_id} <= ${stop_id})"
        break
      fi
      if [ "$WIN_COUNT" -ge "$size" ] && [ "$size" -lt "$PER_PAGE" ]; then
        size=$(( size * 2 ))
        if [ "$size" -gt "$PER_PAGE" ]; then size="$PER_PAGE"; fi
        log "page ${page} was full and entirely newer than ${stop_id}; widening the page to ${size}"
        continue
      fi
    fi

    if [ "$WIN_COUNT" -lt "$size" ]; then
      log "page ${page}: end of feed reached"
      break
    fi

    page=$((page + 1))
    if [ "$page" -gt "$limit" ]; then
      log "ERROR: page limit (${limit}) reached before the walk completed"
      return 1
    fi
  done

  sort -t "$(printf '\t')" -k1,1n -u "$WORK/records.tsv" \
    | sort -t "$(printf '\t')" -k1,1nr > "$WORK/unique.tsv"
  UNIQUE_IDS="$(wc -l < "$WORK/unique.tsv" | tr -d ' ')"
  LAST_DATE="$(cut -f2 "$WORK/unique.tsv" | sort | tail -1)"
  LAST_ID="$(cut -f1 "$WORK/unique.tsv" | sort -n | tail -1)"
  log "pages=${page} fetched=${SEEN} distinct_ids=${UNIQUE_IDS} api_total=${GLOBAL_TOTAL} requests=${REQUEST_COUNT}"
}

# ---------------------------------------------------------------------------

[ -f "$RAW" ] || : > "$RAW"
: > "$WORK/records.tsv"
SEEN=0
UNIQUE_IDS=0
LAST_DATE=""
LAST_ID=0
NEED_FULL=0
NEW_COUNT=0
GLOBAL_TOTAL=0
NEWEST_ID=0

global_total
log "api global total: ${GLOBAL_TOTAL} (newest id ${NEWEST_ID})"

if [ "$MODE" = "full" ]; then
  enum_ok=0
  attempt=1
  while [ "$attempt" -le "$MAX_ENUM_ATTEMPTS" ]; do
    # Records inserted while the walk runs are legitimately not part of this
    # snapshot, so the snapshot is checked against the total read beforehand.
    if enumerate 0 && [ "$UNIQUE_IDS" -ge "$GLOBAL_TOTAL" ]; then
      enum_ok=1
      break
    fi
    log "enumeration attempt ${attempt}/${MAX_ENUM_ATTEMPTS} short: ${UNIQUE_IDS} of ${GLOBAL_TOTAL}"
    attempt=$((attempt + 1))
  done
  if [ "$enum_ok" -ne 1 ]; then
    log "ERROR: could not enumerate the feed completely; ${RAW} left untouched"
    exit 1
  fi

elif [ "$MODE" = "incremental" ]; then
  STOP_ID="$(jq -r '.last_id // 0' "$STATE" 2>/dev/null || echo 0)"
  if [ -z "$STOP_ID" ] || [ "$STOP_ID" = "null" ]; then STOP_ID=0; fi

  if [ "$STOP_ID" -gt 0 ] && [ "$NEWEST_ID" -gt "$STOP_ID" ]; then
    # Ids grow by about two per record, so the number of records added since the
    # last run is roughly half the id delta. Start at 1.5x that estimate with a
    # floor; enumerate() widens the page when the estimate turns out to be short.
    need=$(( (NEWEST_ID - STOP_ID) * 3 / 4 + 20 ))
    if [ "$need" -lt 20 ]; then need=20; fi
    if [ "$need" -gt "$PER_PAGE" ]; then need="$PER_PAGE"; fi
    log "id delta $((NEWEST_ID - STOP_ID)) -> first page size ${need}"
    enumerate "$STOP_ID" "$need"
  elif [ "$STOP_ID" -gt 0 ]; then
    # The newest id has not advanced, so nothing was inserted since the last run
    # and no page needs to be fetched at all: only the published size is checked,
    # which needs no extra request beyond the probe already made.
    log "no new records (newest id ${NEWEST_ID} <= last_id ${STOP_ID})"
    RAW_LINES="$(awk 'NF' "$RAW" | wc -l | tr -d ' ')"
    if [ $(( RAW_LINES - GLOBAL_TOTAL )) -gt "$REMOVAL_TOLERANCE" ]; then
      flag_reconcile "published=${RAW_LINES} exceeds api_total=${GLOBAL_TOTAL}"
    fi
    log "published=${RAW_LINES} api_total=${GLOBAL_TOTAL}; nothing to publish"
    # Reaching the API at all clears the outage streak, even when it had nothing
    # new to offer.
    if [ "$(jq -r '.upstream_failures // 0' "$STATE" 2>/dev/null || echo 0)" != "0" ]; then
      publish_state 0
    fi
    exit 0
  else
    log "walking descending pages until id <= ${STOP_ID}"
    enumerate "$STOP_ID"
  fi
else
  log "ERROR: unknown mode '${MODE}' (expected: incremental|full)"
  exit 2
fi

if [ "$UNIQUE_IDS" -eq 0 ]; then
  log "no records; nothing to publish"
  exit 0
fi

cut -f3 "$WORK/unique.tsv" | awk 'NF && !seen[$0]++' > "$WORK/api_urls.txt"

if [ "$MODE" = "full" ]; then
  cp "$WORK/api_urls.txt" "$WORK/next_raw.txt"
else
  awk 'NR==FNR { seen[$0]=1; next } !($0 in seen) { print; seen[$0]=1 }' \
      "$RAW" "$WORK/api_urls.txt" > "$WORK/new_urls.txt"
  NEW_COUNT="$(wc -l < "$WORK/new_urls.txt" | tr -d ' ')"
  cat "$WORK/new_urls.txt" "$RAW" > "$WORK/next_raw.txt"
  log "new urls: ${NEW_COUNT}"
fi

awk 'NF { print "||" $0 "^" }' "$WORK/next_raw.txt" > "$WORK/next_ubo.txt"

RAW_LINES="$(awk 'NF' "$WORK/next_raw.txt" | wc -l | tr -d ' ')"
UBO_LINES="$(grep -c '^||' "$WORK/next_ubo.txt" || true)"
if [ "$RAW_LINES" != "$UBO_LINES" ]; then
  log "ERROR: integrity check failed (raw=${RAW_LINES} ubo=${UBO_LINES})"
  exit 1
fi
if [ "$RAW_LINES" -lt "$MIN_PLAUSIBLE_URLS" ]; then
  log "ERROR: refusing to publish an implausibly small list (${RAW_LINES} urls)"
  exit 1
fi

# The published list outgrowing the API means records were removed upstream.
if [ $(( RAW_LINES - GLOBAL_TOTAL )) -gt "$REMOVAL_TOLERANCE" ]; then
  flag_reconcile "published=${RAW_LINES} exceeds api_total=${GLOBAL_TOTAL}"
fi

case "${DRY_RUN:-0}" in
  1|true|yes)
    log "DRY_RUN: would publish ${RAW_LINES} urls (+${NEW_COUNT} new, reconcile=${NEED_FULL})"
    exit 0
    ;;
esac

mv "$WORK/next_raw.txt" "$RAW"
mv "$WORK/next_ubo.txt" "$UBO"

PREV_ID="$(jq -r '.last_id // empty' "$STATE" 2>/dev/null || true)"
PREV_COUNT="$(jq -r '.url_count // empty' "$STATE" 2>/dev/null || true)"
if [ "$PREV_ID" = "$LAST_ID" ] && [ "$PREV_COUNT" = "$RAW_LINES" ]; then
  log "watermark unchanged (last_id ${LAST_ID}); state file left untouched"
else
  jq -n --arg mode "$MODE" --arg last_date "$LAST_DATE" --argjson last_id "$LAST_ID" \
        --argjson url_count "$RAW_LINES" --argjson api_total "$GLOBAL_TOTAL" \
        --arg updated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        '{mode:$mode,last_date:$last_date,last_id:$last_id,url_count:$url_count,
          api_total:$api_total,updated_at:$updated_at,upstream_failures:0}' > "$STATE"
fi

git add "$RAW" "$UBO" "$STATE"

attempt=0
while :; do
  if git diff --cached --quiet; then
    log "nothing to publish (${RAW_LINES} urls)"
    exit 0
  fi
  git commit -q -m "chore: ${MODE} sync - ${RAW_LINES} urls"

  if git push -q origin HEAD:main; then
    log "pushed: ${RAW_LINES} urls (mode ${MODE}, +${NEW_COUNT} new)"
    if [ -n "${GITHUB_OUTPUT:-}" ]; then
      printf 'pushed=true\n' >> "$GITHUB_OUTPUT"
      printf 'commit_sha=%s\n' "$(git rev-parse HEAD)" >> "$GITHUB_OUTPUT"
    fi
    exit 0
  fi

  attempt=$((attempt + 1))
  if [ "$attempt" -ge "$MAX_PUSH_ATTEMPTS" ]; then
    log "ERROR: push rejected ${MAX_PUSH_ATTEMPTS} times"
    exit 1
  fi
  log "push rejected; refreshing remote and re-applying (attempt ${attempt})"
  git fetch -q --depth 1 origin main
  git reset -q --hard origin/main
  sleep $((attempt * 5))

  if [ "$MODE" = "full" ]; then
    cp "$WORK/api_urls.txt" "$WORK/next_raw.txt"
  else
    awk 'NR==FNR { seen[$0]=1; next } !($0 in seen) { print; seen[$0]=1 }' \
        "$RAW" "$WORK/api_urls.txt" > "$WORK/new_urls.txt"
    cat "$WORK/new_urls.txt" "$RAW" > "$WORK/next_raw.txt"
  fi
  awk 'NF { print "||" $0 "^" }' "$WORK/next_raw.txt" > "$WORK/next_ubo.txt"
  mv "$WORK/next_raw.txt" "$RAW"
  mv "$WORK/next_ubo.txt" "$UBO"
  git add "$RAW" "$UBO" "$STATE"
done
