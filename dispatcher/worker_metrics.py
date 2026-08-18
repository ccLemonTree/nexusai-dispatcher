from __future__ import annotations

import asyncio
import csv
import os
import re
import socket
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo


SHANGHAI = ZoneInfo("Asia/Shanghai")


class WorkerCallMetrics:
    """Batch Worker HTTP attempt counts into per-minute daily CSV tables."""

    def __init__(
        self,
        directory: str | Path | None = None,
        dispatcher: str | None = None,
        retention_days: int | None = None,
    ) -> None:
        self.root = Path(
            directory or os.getenv("WORKER_METRICS_DIR", "/app/data/worker-metrics")
        )
        self.dispatcher = dispatcher or os.getenv("DISPATCHER_ID") or socket.gethostname()
        safe_dispatcher = re.sub(r"[^A-Za-z0-9_.-]", "_", self.dispatcher)
        self.directory = self.root / safe_dispatcher
        self.retention_days = max(
            1,
            retention_days
            if retention_days is not None
            else int(os.getenv("WORKER_METRICS_RETENTION_DAYS", "3")),
        )
        self._counts: Counter[tuple[str, str]] = Counter()
        self._lock = asyncio.Lock()

    def record(self, worker: str, now: datetime | None = None) -> None:
        timestamp = now or datetime.now(SHANGHAI)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=SHANGHAI)
        else:
            timestamp = timestamp.astimezone(SHANGHAI)
        self._counts[(timestamp.strftime("%Y-%m-%d %H:%M"), worker)] += 1

    async def flush(self, today: date | None = None) -> None:
        async with self._lock:
            counts = self._counts
            self._counts = Counter()
        await asyncio.to_thread(
            self._write,
            counts,
            today or datetime.now(SHANGHAI).date(),
        )

    def _write(self, counts: Counter[tuple[str, str]], today: date) -> None:
        rows_by_day: dict[str, list[tuple[str, str, int]]] = {}
        for (minute, worker), calls in counts.items():
            rows_by_day.setdefault(minute[:10], []).append((minute, worker, calls))

        if rows_by_day:
            self.directory.mkdir(parents=True, exist_ok=True)
        for day, rows in rows_by_day.items():
            path = self.directory / f"worker_calls_{day}.csv"
            with path.open("a", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                if file.tell() == 0:
                    writer.writerow(("minute", "worker", "dispatcher", "calls"))
                writer.writerows(
                    (minute, worker, self.dispatcher, calls)
                    for minute, worker, calls in sorted(rows)
                )

        cutoff = today - timedelta(days=self.retention_days - 1)
        for path in self.root.glob("*/worker_calls_*.csv"):
            try:
                table_day = date.fromisoformat(path.stem.removeprefix("worker_calls_"))
            except ValueError:
                continue
            if table_day < cutoff:
                path.unlink(missing_ok=True)
