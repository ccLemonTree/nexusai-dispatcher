# Worker Call Metrics Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Persist per-Dispatcher Worker HTTP call attempts in daily CSV tables and retain only the latest three calendar days.

**Architecture:** `WorkerClient` records an in-memory count immediately before each HTTP POST. A small standard-library metrics helper periodically appends completed minute buckets to one daily CSV file per Dispatcher hostname; rows can be summed across replicas without treating one replica as global data. CSV persistence runs in a worker thread and never blocks the request event loop.

**Tech Stack:** Python standard library (`asyncio`, `csv`, `datetime`, `pathlib`), existing Docker Compose volume.

---

### Task 1: Verify persistence behavior with a failing test

**Files:**

- Create: `tests/test_worker_metrics.py`
- Create: `dispatcher/worker_metrics.py`

**Step 1: Write the failing test**

```python
metrics = WorkerCallMetrics(tmp_path, "dispatcher-a")
metrics.record("http://10.0.0.1:8080", now)
metrics.record("http://10.0.0.1:8080", now)
await metrics.flush()
assert csv_row == ["2026-08-18 14:59", "http://10.0.0.1:8080", "dispatcher-a", "2"]
```

**Step 2: Run the test to verify it fails**

Run: `python -m unittest tests.test_worker_metrics`

Expected: FAIL because `WorkerCallMetrics` does not exist.

**Step 3: Write the minimal implementation**

Add `record()`, `flush()`, and retention cleanup. Use one `asyncio.Lock`, `asyncio.to_thread`, and append-only CSV rows.

**Step 4: Run the test to verify it passes**

Run: `python -m unittest tests.test_worker_metrics`

Expected: PASS.

### Task 2: Connect metrics to the HTTP dispatch boundary

**Files:**

- Modify: `dispatcher/worker_http.py`
- Modify: `tests/test_worker_routing.py`

**Step 1: Write the failing test**

Assert two actual HTTP attempts (a 429 retry and a 200 retry) produce one count for each Worker URL.

**Step 2: Run the test to verify it fails**

Run: `python -m unittest tests.test_worker_routing`

Expected: FAIL because Worker attempts are not recorded.

**Step 3: Write the minimal implementation**

Construct metrics in `WorkerClient`, start its minute flush task with the existing client lifecycle, and call `record(url)` directly before each POST.

**Step 4: Run the tests to verify they pass**

Run: `python -m unittest tests.test_worker_metrics tests.test_worker_routing tests.test_consumer`

Expected: PASS.

### Task 3: Persist data outside the container and document it

**Files:**

- Modify: `.gitignore`
- Modify: `docker-compose.yml`
- Modify: `README.md`

**Step 1: Add the runtime directory to `.gitignore`**

Add `data/worker-metrics/`.

**Step 2: Mount the runtime directory**

Mount `./data/worker-metrics:/app/data/worker-metrics` for each Dispatcher service.

**Step 3: Document CSV columns and the three-day retention behavior**

Add `WORKER_METRICS_DIR` and `WORKER_METRICS_RETENTION_DAYS` configuration rows.

**Step 4: Validate**

Run: `docker compose config` with required environment variables set, then `python -m compileall dispatcher`.

### Task 4: Commit and deploy the verified change

**Files:**

- Modify: only the files above

**Step 1: Review staged diff and preserve unrelated IDE files**

Run: `git diff --check` and `git status --short`.

**Step 2: Commit and push**

Commit only the metrics files, then push `codex/dispatcher-worker-decoupling`.

**Step 3: Rebuild only the Dispatcher on the Docker test server**

Verify a new local-image inference message yields a CSV row and the file survives the container replacement.
