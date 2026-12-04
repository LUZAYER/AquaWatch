"""Async concurrency load tester with JWT auth. Reports p50/p95/p99, throughput, error rate.

Run against a live server:  python scripts/loadtest.py
Set AQUAPULSE_LOAD_USER / AQUAPULSE_LOAD_PASS to an existing account, or let
the script register a throwaway viewer account. Public-read deployments can
set AQUAPULSE_PUBLIC_QUEUE=1; this script still demonstrates bearer auth.
"""
import asyncio
import os
import statistics
import time

import httpx

BASE = os.environ.get("AQUAPULSE_BASE_URL", "http://localhost:8000")
URL = f"{BASE}/api/queue"
CONCURRENCY = int(os.environ.get("AQUAPULSE_LOAD_CONCURRENCY", "20"))
TOTAL_REQUESTS = int(os.environ.get("AQUAPULSE_LOAD_REQUESTS", "200"))
USER = os.environ.get("AQUAPULSE_LOAD_USER", "loadtest_viewer")
PASS = os.environ.get("AQUAPULSE_LOAD_PASS", "LoadTest!2026")


async def get_token(client: httpx.AsyncClient) -> str:
    r = await client.post(f"{BASE}/api/auth/login", json={"username": USER, "password": PASS})
    if r.status_code == 200:
        return r.json()["token"]
    r = await client.post(f"{BASE}/api/auth/register", json={"username": USER, "password": PASS, "role": "viewer"})
    r.raise_for_status()
    return r.json()["token"]


async def worker(client: httpx.AsyncClient, headers: dict, latencies: list, errors: list):
    start = time.perf_counter()
    try:
        r = await client.get(URL, headers=headers, timeout=10.0)
        if r.status_code != 200:
            errors.append(r.status_code)
    except Exception as e:  # noqa: BLE001
        errors.append(str(e))
    latencies.append((time.perf_counter() - start) * 1000.0)


async def main():
    latencies, errors = [], []
    async with httpx.AsyncClient() as client:
        token = await get_token(client)
        headers = {"Authorization": f"Bearer {token}"}
        t0 = time.perf_counter()
        for i in range(0, TOTAL_REQUESTS, CONCURRENCY):
            batch = [worker(client, headers, latencies, errors) for _ in range(min(CONCURRENCY, TOTAL_REQUESTS - i))]
            await asyncio.gather(*batch)
    total_s = time.perf_counter() - t0
    latencies.sort()
    p50 = statistics.median(latencies)
    p95 = latencies[max(0, int(len(latencies) * 0.95) - 1)]
    p99 = latencies[max(0, int(len(latencies) * 0.99) - 1)]
    print(f"Requests: {TOTAL_REQUESTS} | Concurrency: {CONCURRENCY} | Duration: {total_s:.2f}s")
    print(f"Throughput: {TOTAL_REQUESTS / total_s:.1f} req/s | Errors: {len(errors)} ({len(errors)/TOTAL_REQUESTS*100:.2f}%)")
    print(f"Latency (ms) -> p50: {p50:.1f} | p95: {p95:.1f} | p99: {p99:.1f}")


if __name__ == "__main__":
    asyncio.run(main())
