import csv
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from dispatcher import worker_http


class WorkerCallMetricsTest(unittest.IsolatedAsyncioTestCase):
    async def test_utc_timestamp_is_saved_in_shanghai_time(self):
        metrics_class = getattr(worker_http, "WorkerCallMetrics", None)
        self.assertIsNotNone(metrics_class)

        with TemporaryDirectory() as directory:
            metrics = metrics_class(directory, "dispatcher-a", retention_days=3)
            now = datetime(2026, 8, 18, 7, 16, 30, tzinfo=timezone.utc)
            metrics.record(
                "nexusai-worker1", "http://10.0.0.1:8080", now=now
            )
            await metrics.flush(today=date(2026, 8, 18))

            path = (
                Path(directory)
                / "dispatcher-a"
                / "worker_calls_2026-08-18.csv"
            )
            with path.open(encoding="utf-8", newline="") as file:
                row = next(csv.DictReader(file))

        self.assertEqual("2026-08-18 15:16", row["minute"])

    async def test_flush_writes_one_daily_row_per_worker_and_minute(self):
        metrics_class = getattr(worker_http, "WorkerCallMetrics", None)
        self.assertIsNotNone(metrics_class)

        with TemporaryDirectory() as directory:
            metrics = metrics_class(directory, "dispatcher-a", retention_days=3)
            now = datetime(2026, 8, 18, 14, 59, 30)
            metrics.record(
                "nexusai-worker1", "http://10.0.0.1:8080", now=now
            )
            metrics.record(
                "nexusai-worker1", "http://10.0.0.1:8080", now=now
            )
            await metrics.flush(today=now.date())

            path = (
                Path(directory)
                / "dispatcher-a"
                / "worker_calls_2026-08-18.csv"
            )
            with path.open(encoding="utf-8", newline="") as file:
                rows = list(csv.DictReader(file))

        self.assertEqual(
            [
                {
                    "minute": "2026-08-18 14:59",
                    "worker_id": "nexusai-worker1",
                    "worker_ip": "http://10.0.0.1:8080",
                    "dispatcher": "dispatcher-a",
                    "calls": "2",
                }
            ],
            rows,
        )

    async def test_flush_migrates_existing_legacy_table(self):
        metrics_class = getattr(worker_http, "WorkerCallMetrics", None)
        self.assertIsNotNone(metrics_class)

        with TemporaryDirectory() as directory:
            path = (
                Path(directory)
                / "dispatcher-a"
                / "worker_calls_2026-08-18.csv"
            )
            path.parent.mkdir(parents=True)
            path.write_text(
                "minute,worker,dispatcher,calls\n"
                "2026-08-18 14:58,http://10.0.0.1:8080,dispatcher-a,1\n",
                encoding="utf-8",
            )
            metrics = metrics_class(directory, "dispatcher-a", retention_days=3)
            metrics.record(
                "nexusai-worker1",
                "http://10.0.0.1:8080",
                now=datetime(2026, 8, 18, 14, 59),
            )
            await metrics.flush(today=date(2026, 8, 18))

            with path.open(encoding="utf-8", newline="") as file:
                rows = list(csv.DictReader(file))

        self.assertEqual(
            [
                {
                    "minute": "2026-08-18 14:58",
                    "worker_id": "http://10.0.0.1:8080",
                    "worker_ip": "http://10.0.0.1:8080",
                    "dispatcher": "dispatcher-a",
                    "calls": "1",
                },
                {
                    "minute": "2026-08-18 14:59",
                    "worker_id": "nexusai-worker1",
                    "worker_ip": "http://10.0.0.1:8080",
                    "dispatcher": "dispatcher-a",
                    "calls": "1",
                },
            ],
            rows,
        )

    async def test_flush_removes_tables_older_than_three_calendar_days(self):
        metrics_class = getattr(worker_http, "WorkerCallMetrics", None)
        self.assertIsNotNone(metrics_class)

        with TemporaryDirectory() as directory:
            root = Path(directory)
            for day in ("2026-08-14", "2026-08-16"):
                path = root / "other-dispatcher" / f"worker_calls_{day}.csv"
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("minute,worker,dispatcher,calls\n", encoding="utf-8")

            metrics = metrics_class(root, "dispatcher-a", retention_days=3)
            await metrics.flush(today=date(2026, 8, 18))

            self.assertFalse(
                (root / "other-dispatcher" / "worker_calls_2026-08-14.csv").exists()
            )
            self.assertTrue(
                (root / "other-dispatcher" / "worker_calls_2026-08-16.csv").exists()
            )


if __name__ == "__main__":
    unittest.main()
