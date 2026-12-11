"""Run one observable batch of course-delivery work."""

from dataclasses import asdict
import json
import os

from infrai import InfraiClient
from queue_worker import CourseDeliveryJob, CourseDeliveryWorker, EducatorReport


def deliver(job: CourseDeliveryJob) -> None:
    print(json.dumps({"event": "course_delivered", "course_id": job.course_id,
                      "learner_id": job.learner_id}))


def report(result: EducatorReport) -> None:
    print(json.dumps({"event": "educator_report", **asdict(result)}))


if __name__ == "__main__":
    client = InfraiClient()
    worker = CourseDeliveryWorker(client, deliver, report, queue=os.environ["INFRAI_QUEUE"])
    completed = worker.run_once()
    print(json.dumps({"event": "batch_complete", "jobs": len(completed)}))

