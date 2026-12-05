"""Kafka producer for ListenBrainz listens.

  replay : sends the recorded sample in arrival order at a configurable speed
           (--speed 60 = one hour of data per minute)
  live   : polls the public ListenBrainz API (at most 1 call per second) and
           can record the events for a later replay (--record)

--late-fraction, --dup-fraction and --malformed-fraction inject faults for the
cleaning and watermark experiments.
"""
import argparse
import gzip
import heapq
import json
import os
import random
import signal
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample" / "listens_sample.jsonl.gz"
LB_API = "https://api.listenbrainz.org/1/user/{user}/listens"
USER_AGENT = os.getenv("LB_USER_AGENT", "dpa-student-project/0.1 ( https://listenbrainz.org )")

running = True


def stop(*_):
    global running
    running = False


def parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def to_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Sender:
    """Thin wrapper around confluent_kafka.Producer that keeps counters."""

    def __init__(self, bootstrap: str, topic: str):
        self.topic = topic
        self.p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50,
                           "client.id": "listens-producer"})
        self.sent = 0
        self.failed = 0

    def _cb(self, err, _msg):
        if err is not None:
            self.failed += 1

    def send(self, key, value: str):
        while True:
            try:
                self.p.produce(self.topic, key=None if key is None else str(key),
                               value=value.encode("utf-8"), on_delivery=self._cb)
                break
            except BufferError:          # local queue full: let it drain
                self.p.poll(0.5)
        self.sent += 1
        self.p.poll(0)

    def close(self):
        self.p.flush(30)


def user_key(ev: dict):
    return ev.get("user_id") if ev.get("user_id") is not None else ev.get("user_name")


# --------------------------------------------------------------------------- replay
def replay(a, sender: Sender):
    rng = random.Random(a.seed)
    late_heap = []                 # (release_data_time, seq, line)
    seq = 0
    stats = {"read": 0, "late_held": 0, "duplicated": 0, "malformed": 0}

    first_data_t = None
    start_wall = time.monotonic()

    def wait_until(data_t: float):
        if a.speed <= 0 or first_data_t is None:
            return
        target = start_wall + (data_t - first_data_t) / a.speed
        while running:
            delay = target - time.monotonic()
            if delay <= 0:
                return
            sender.p.poll(min(delay, 0.2))

    def flush_late(upto: float):
        while late_heap and late_heap[0][0] <= upto:
            _, _, held = heapq.heappop(late_heap)
            sender.send(held[0], held[1])

    # Data time of the last event that will be replayed: an event is only held
    # back if it can be released (data_t + late_minutes) before the replay ends,
    # so every injected late event arrives EXACTLY late_minutes late.
    last_data_t = None
    if a.late_fraction > 0:
        with gzip.open(a.sample, "rt", encoding="utf-8") as f:
            for i, line in enumerate(f):
                if a.limit and i >= a.limit:
                    break
                if line.strip():
                    last_data_t = parse_iso(json.loads(line)["created"]).timestamp()

    with gzip.open(a.sample, "rt", encoding="utf-8") as f:
        for line in f:
            if not running or (a.limit and stats["read"] >= a.limit):
                break
            line = line.strip()
            if not line:
                continue
            ev = json.loads(line)
            stats["read"] += 1
            data_t = parse_iso(ev["created"]).timestamp()
            if first_data_t is None:
                first_data_t = data_t

            wait_until(data_t)
            flush_late(data_t)
            key = user_key(ev)

            r = rng.random()
            if r < a.malformed_fraction:
                stats["malformed"] += 1
                broken = rng.choice([line[: len(line) // 2],            # truncated JSON
                                     line.replace('"listened_at"', '"listened_at_x"'),  # missing field
                                     "not json at all"])
                sender.send(key, broken)
                continue
            if (r < a.malformed_fraction + a.late_fraction
                    and data_t + a.late_minutes * 60 <= last_data_t):
                stats["late_held"] += 1
                seq += 1
                heapq.heappush(late_heap, (data_t + a.late_minutes * 60, seq, (key, line)))
                continue

            sender.send(key, line)
            if rng.random() < a.dup_fraction:
                stats["duplicated"] += 1
                sender.send(key, line)

            if stats["read"] % 5000 == 0:
                print(f"  {stats['read']:>7,} read | data time {ev['created']} | sent {sender.sent:,}",
                      flush=True)

    # safety net (normally empty: every held event was released on time above)
    flush_late(float("inf"))
    return stats


# --------------------------------------------------------------------------- live
def lb_get(user: str, min_ts: int, count: int = 100):
    url = LB_API.format(user=urllib.parse.quote(user)) + "?" + urllib.parse.urlencode(
        {"min_ts": min_ts, "count": count})
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    token = os.getenv("LB_TOKEN")
    if token:
        req.add_header("Authorization", f"Token {token}")
    with urllib.request.urlopen(req, timeout=20) as r:
        body = json.load(r)
        reset_in = float(r.headers.get("X-RateLimit-Reset-In") or 0)
        remaining = int(r.headers.get("X-RateLimit-Remaining") or 1)
    return body["payload"]["listens"], remaining, reset_in


def normalise(listen: dict) -> dict:
    """API listen -> same flat record as the Spark dump / replay sample."""
    tm = listen.get("track_metadata") or {}
    mm = tm.get("mbid_mapping") or {}
    return {
        "listened_at": to_iso(listen["listened_at"]) if listen.get("listened_at") is not None else None,
        "created": to_iso(listen["inserted_at"]) if listen.get("inserted_at") is not None else None,
        "user_id": None,
        "user_name": listen.get("user_name"),
        "recording_msid": listen.get("recording_msid"),
        "artist_name": tm.get("artist_name"),
        "artist_credit_id": None,
        "release_name": tm.get("release_name"),
        "release_mbid": mm.get("release_mbid"),
        "recording_name": tm.get("track_name"),
        "recording_mbid": mm.get("recording_mbid"),
        "artist_credit_mbids": mm.get("artist_mbids"),
    }


def live(a, sender: Sender):
    users = [u.strip() for u in a.users.split(",") if u.strip()]
    if not users:
        raise SystemExit("--mode live needs --users name1,name2,...")
    since = {u: int(time.time()) - a.lookback_minutes * 60 for u in users}
    rec = None
    if a.record:
        # relative paths are taken from the repository root, like the replay sample
        rec_path = Path(a.record) if Path(a.record).is_absolute() else ROOT / a.record
        rec_path.parent.mkdir(parents=True, exist_ok=True)
        rec = gzip.open(rec_path, "at", encoding="utf-8")
        print(f"recording to {rec_path}")
    stats = {"api_calls": 0, "api_errors": 0, "listens": 0}
    print(f"live mode: polling {len(users)} users every {a.poll_seconds}s"
          + (f" for {a.run_seconds:g}s" if a.run_seconds else " (Ctrl+C to stop)"))
    end = time.monotonic() + a.run_seconds if a.run_seconds else float("inf")
    try:
        while running and time.monotonic() < end:
            loop_start = time.monotonic()
            for u in users:
                if not running:
                    break
                try:
                    listens, remaining, reset_in = lb_get(u, since[u])
                    stats["api_calls"] += 1
                except urllib.error.HTTPError as e:
                    stats["api_errors"] += 1
                    if e.code == 429:
                        wait = float(e.headers.get("X-RateLimit-Reset-In") or 10)
                        print(f"  rate limited, waiting {wait:.0f}s")
                        time.sleep(wait)
                    else:
                        print(f"  {u}: HTTP {e.code}")
                    continue
                except (urllib.error.URLError, TimeoutError) as e:
                    stats["api_errors"] += 1
                    print(f"  {u}: {e}")
                    time.sleep(1)
                    continue

                # API returns newest first -> send oldest first
                for listen in sorted(listens, key=lambda x: x.get("listened_at") or 0):
                    rec_line = json.dumps(normalise(listen), ensure_ascii=False)
                    sender.send(user_key(json.loads(rec_line)), rec_line)
                    if rec:
                        rec.write(rec_line + "\n")
                    stats["listens"] += 1
                    since[u] = max(since[u], int(listen.get("listened_at") or 0))

                # API limit: about one call per second, respect the headers
                time.sleep(max(1.0, reset_in if remaining <= 1 else 0))
            print(f"  {time.strftime('%H:%M:%S')} listens sent so far: {stats['listens']:,}", flush=True)
            rest = min(a.poll_seconds - (time.monotonic() - loop_start), end - time.monotonic())
            while running and rest > 0:
                time.sleep(min(rest, 0.5))
                rest -= 0.5
    finally:
        if rec:
            rec.close()
    return stats


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["replay", "live"], default="replay")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    p.add_argument("--topic", default="listens")
    # replay
    p.add_argument("--sample", default=str(SAMPLE))
    p.add_argument("--speed", type=float, default=60.0,
                   help="replay speed factor (60 = 1 h of data per minute, 0 = as fast as possible)")
    p.add_argument("--limit", type=int, default=0, help="stop after N events (0 = all)")
    p.add_argument("--late-fraction", type=float, default=0.0)
    p.add_argument("--late-minutes", type=float, default=60.0)
    p.add_argument("--dup-fraction", type=float, default=0.0)
    p.add_argument("--malformed-fraction", type=float, default=0.0)
    p.add_argument("--seed", type=int, default=42)
    # live
    p.add_argument("--users", default="", help="comma-separated ListenBrainz user names")
    p.add_argument("--poll-seconds", type=float, default=30.0)
    p.add_argument("--lookback-minutes", type=int, default=60)
    p.add_argument("--run-seconds", type=float, default=0,
                   help="live: stop after this many seconds (0 = until Ctrl+C)")
    p.add_argument("--record", default="", help="also save the live events to this .jsonl.gz")
    a = p.parse_args()
    # relative paths are taken from the repository root (scripts run from /workspace)
    a.sample = str(Path(a.sample) if Path(a.sample).is_absolute() else ROOT / a.sample)

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    sender = Sender(a.bootstrap, a.topic)
    t0 = time.monotonic()
    print(f"producer: mode={a.mode} topic={a.topic} bootstrap={a.bootstrap}"
          + (f" speed=x{a.speed:g}" if a.mode == "replay" else ""), flush=True)
    try:
        stats = replay(a, sender) if a.mode == "replay" else live(a, sender)
    finally:
        sender.close()
    elapsed = time.monotonic() - t0
    print(f"done in {elapsed:.1f}s | messages sent {sender.sent:,} | delivery failures {sender.failed:,}")
    print("stats:", json.dumps(stats))
    if sender.failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
