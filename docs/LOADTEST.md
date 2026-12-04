# Load Test Results

Method: `tests/load_test.py`, async `httpx`, concurrency **20**, **200** total requests, timeout 10s, target `GET /api/queue` (the documented meaningful path: fusion + ranked queue + case). Reset baseline before run. `Errors` = non-200 + exceptions; `%` error rate.

## Run: Docker Compose container (python:3.11-slim, BuildKit)
```text
Requests: 200 | Concurrency: 20 | Duration: 2.54s
Throughput: 78.8 req/s | Errors: 0 (0.00%)
Latency (ms) -> p50: 163.5 | p95: 260.6 | p99: 289.4
```

## Run: local uvicorn (Python 3.13)
```text
Requests: 200 | Concurrency: 20 | Duration: 4.69s
Throughput: 42.6 req/s | Errors: 0 (0.00%)
Latency (ms) -> p50: 239.0 | p95: 1693.3 | p99: 1749.6
```

## Reproduce
```bash
docker compose up --build -d        # or local uvicorn
python tests/load_test.py
```

## Notes
- `/api/queue` runs 4 roles + Policy Fusion + (CPU TF-IDF citizen NLP) + append-only SQLite case writes. p95/p99 higher on local Python 3.13 due to threadpool + CPU; 0% error rate at modest concurrency. Case DB access is serialized (RLock) + single shared SQLite connection (StaticPool) to avoid pool exhaustion / `database is locked`. 
- Prometheus `/metrics` exposes `aquapulse_http_requests_total`, `aquapulse_http_latency_seconds`, `aquapulse_fusion_runs_total`, etc. 
