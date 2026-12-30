import time
from concurrent.futures import ThreadPoolExecutor
import requests


def hit_endpoint(url: str) -> tuple[int, float]:
    t0 = time.perf_counter()
    resp = requests.get(url, timeout=10)
    return resp.status_code, (time.perf_counter() - t0) * 1000.0


def run_load_test(urls: list[str], total_requests: int = 100, concurrency: int = 10) -> None:
    targets = [urls[i % len(urls)] for i in range(total_requests)]
    latencies_ms: list[float] = []
    status_counts: dict[int, int] = {}

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for code, ms in pool.map(hit_endpoint, targets):
            status_counts[code] = status_counts.get(code, 0) + 1
            latencies_ms.append(ms)
    total_time = time.perf_counter() - start

    latencies_ms.sort()
    p95 = latencies_ms[int(0.95 * len(latencies_ms)) - 1]
    print(f"Total Requests: {total_requests} | Duration: {total_time:.2f}s | RPS: {total_requests / total_time:.2f}")
    print(f"Status Codes: {status_counts} | Avg Latency: {sum(latencies_ms)/len(latencies_ms):.2f}ms | P95: {p95:.2f}ms")


if __name__ == "__main__":
    # Start two replicas on ports 8001 and 8002 before running this test
    run_load_test(
        urls=[
            "http://127.0.0.1:8001/districts",
            "http://127.0.0.1:8002/alerts",
        ],
        total_requests=100,
        concurrency=10,
    )