import asyncio
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "src"))

from jobqueue import AsyncJobQueue, JobStatus


class AsyncJobQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_processes_jobs_with_bounded_workers(self) -> None:
        active = 0
        peak = 0

        async def handler(payload: dict[str, int]) -> int:
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1
            return payload["value"] * 2

        async with AsyncJobQueue(handler, workers=2) as queue:
            ids = [await queue.submit({"value": value}) for value in range(6)]
            jobs = [await queue.wait(job_id, timeout=1) for job_id in ids]

        self.assertEqual([job.result for job in jobs], [0, 2, 4, 6, 8, 10])
        self.assertEqual(peak, 2)
        self.assertTrue(all(job.status is JobStatus.SUCCEEDED for job in jobs))

    async def test_retries_then_succeeds(self) -> None:
        attempts = 0

        async def flaky(_: dict[str, object]) -> str:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise ConnectionError("temporary")
            return "ok"

        async with AsyncJobQueue(
            flaky, workers=1, max_retries=2, retry_backoff=0
        ) as queue:
            job_id = await queue.submit({})
            job = await queue.wait(job_id, timeout=1)

        self.assertEqual(job.status, JobStatus.SUCCEEDED)
        self.assertEqual(job.attempts, 3)
        self.assertEqual(job.result, "ok")

    async def test_reports_failed_job_and_metrics(self) -> None:
        async def broken(_: dict[str, object]) -> None:
            raise ValueError("bad input")

        async with AsyncJobQueue(broken, max_retries=0) as queue:
            job_id = await queue.submit({})
            job = await queue.wait(job_id, timeout=1)
            metrics = queue.metrics()

        self.assertEqual(job.status, JobStatus.FAILED)
        self.assertEqual(job.error, "ValueError: bad input")
        self.assertEqual(metrics["failed"], 1)
        self.assertEqual(metrics["total"], 1)


if __name__ == "__main__":
    unittest.main()

