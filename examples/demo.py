import asyncio
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parents[1] / "src"))

from jobqueue import AsyncJobQueue


async def resize_image(payload: dict[str, object]) -> str:
    await asyncio.sleep(0.1)
    return f"resized:{payload['filename']}"


async def main() -> None:
    async with AsyncJobQueue(resize_image, workers=3) as queue:
        job_ids = [
            await queue.submit({"filename": f"photo-{index}.jpg"})
            for index in range(5)
        ]
        for job_id in job_ids:
            job = await queue.wait(job_id)
            print(job.id[:8], job.status.value, job.result)
        print(queue.metrics())


if __name__ == "__main__":
    asyncio.run(main())

