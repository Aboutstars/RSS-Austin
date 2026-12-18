#!/usr/bin/env python3
"""Bounded, opt-in loopback Mock smoke benchmark. No 3rd-party libraries or delivery credentials."""
import argparse
import concurrent.futures
import json
import math
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin", default="http://127.0.0.1:8080")
    parser.add_argument("--count", type=int, default=60, help="requests per scenario, 1 through 250")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--timeout", type=int, default=30, help="seconds per scenario to observe final trace")
    opts = parser.parse_args()
    parsed = urllib.parse.urlsplit(opts.origin)
    if (parsed.scheme != "http" or parsed.hostname not in ("127.0.0.1", "::1")
            or parsed.username or parsed.password or parsed.query or parsed.fragment
            or parsed.path not in ("", "/") or not (1 <= opts.count <= 250)
            or not (1 <= opts.workers <= 16) or not (5 <= opts.timeout <= 120)):
        parser.error("Requires literal HTTP loopback origin and bounded parameters")
    origin = opts.origin.rstrip("/")

    def request(path, data=None):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        r = urllib.request.Request(origin + path, headers={"Content-Type": "application/json"},
                                   data=None if data is None else json.dumps(data).encode())
        try:
            with opener.open(r, timeout=8) as res:
                body = res.read(1024 * 1024)
                return res.status, json.loads(body) if body else None
        except urllib.error.HTTPError as e:
            return e.code, None
        except (urllib.error.URLError, OSError, ValueError):
            return 0, None

    def mock_required():
        status, health = request("/api/manage/mock-runtime")
        if status != 200 or not isinstance(health, dict) or health.get("mode") != "MOCK_ONLY":
            raise SystemExit("Refusing to publish: isolated Mock runtime was not verified.")
        return health

    def percentile(values, q):
        return None if not values else round(sorted(values)[math.ceil(len(values) * q) - 1], 2)

    def scenario(name, mixed, workers):
        before = mock_required()
        stem = uuid.uuid4().hex[:16]
        started = time.monotonic()

        def publish(i):
            mid = "bench-" + stem + "-" + str(i)
            lane = "SUMMARY" if mixed and i % 2 else "REALTIME"
            payload = dict(messageId=mid, templateId=1001, receiver=mid + "@example.test",
                           channel="EMAIL", messageType=lane, subject="Local Mock " + mid, body="Synthetic message.")
            call = time.monotonic()
            stamp = time.time_ns() // 1_000_000
            status, _ = request("/send", payload)
            return mid, lane, status, 1000 * (time.monotonic() - call), stamp

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            result = list(pool.map(publish, range(opts.count)))
        submit_seconds = max(.001, time.monotonic() - started)
        accepted = {mid: (lane, wall) for mid, lane, status, _, wall in result if status == 202}
        todo = set(accepted)
        samples = {"REALTIME": [], "SUMMARY": []}
        evidence = {}
        for _ in range(opts.timeout * 10 + 1):
            if not todo or time.monotonic() - started > submit_seconds + opts.timeout:
                break
            def observe(mid):
                _, snap = request("/local/trace/query", {"messageId": mid})
                if not isinstance(snap, dict):
                    return mid, None
                nodes = [n for a in snap.get("attempts", []) for n in a.get("nodes", [])
                         if n.get("stage") == "CHANNEL" and n.get("status") == "MOCK_ACCEPTED"]
                return mid, nodes[0]["occurredAtMs"] if nodes else None

            with concurrent.futures.ThreadPoolExecutor(max_workers=min(4, workers)) as pool:
                for mid, when in pool.map(observe, sorted(todo)):
                    if when is not None:
                        todo.remove(mid)
                        lane, wall = accepted[mid]
                        samples[lane].append(when - wall)
                        evidence[mid] = when
            if todo:
                time.sleep(.1)
        after = mock_required()
        c0, c1 = before.get("tracePublisher", {}), after.get("tracePublisher", {})
        changes = {key: c1[key] - c0[key] for key in ("confirmed", "dropped") if key in c0 and key in c1}
        return dict(traceQueueCapacity=after.get("traceQueueCapacity"), traceEventCounterDelta=changes,
                    scenario=name, requests=len(result), workers=workers, kafkaAccepted=len(accepted),
                    errors=len(result)-len(accepted), submitSeconds=round(submit_seconds, 3),
                    kafkaAcceptedPerSecond=round(len(accepted)/submit_seconds, 2),
                    http202P99Ms=percentile([x[3] for x in result if x[2] == 202], .99),
                    mockAccepted=len(evidence), unconfirmed=len(todo),
                    realtimeMockP99Ms=percentile(samples["REALTIME"], .99),
                    summaryMockP99Ms=percentile(samples["SUMMARY"], .99),
                    observedDrainSeconds=round(max(0, time.monotonic()-started-submit_seconds), 3))

    trials = [scenario("realtime", False, opts.workers), scenario("half-summary", True, opts.workers),
              scenario("burst-drain", True, min(16, max(2, opts.workers*2)))]
    print(json.dumps(dict(transport="local Mock; no real delivery", trials=trials), indent=2))
    if any(t["errors"] or t["unconfirmed"] for t in trials):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
