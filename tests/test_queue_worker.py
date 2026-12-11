from datetime import datetime, timezone
from types import SimpleNamespace

from queue_worker import CourseDeliveryWorker


class FakeQueue:
    def __init__(self) -> None:
        self.acked = []

    def consume(self, *, queue, max_messages, visibility_timeout):
        assert queue == "course-delivery"
        assert (max_messages, visibility_timeout) == (2, 60)
        return {"messages": [
            {"message_id": "later", "payload": {"course_id": "python-201",
             "learner_id": "lin", "educator_id": "ada",
             "deadline": "2027-01-03T09:00:00+00:00"}},
            {"message_id": "expired", "payload": {"course_id": "rag-101",
             "learner_id": "sam", "educator_id": "ada",
             "deadline": "2027-01-01T09:00:00+00:00"}},
        ]}

    def ack(self, *, queue, message_id):
        assert queue == "course-delivery"
        self.acked.append(message_id)
        return {}


def test_worker_prioritizes_deadlines_and_reports_expired_delivery():
    queue = FakeQueue()
    delivered, reports = [], []
    worker = CourseDeliveryWorker(
        SimpleNamespace(queue=queue),
        lambda job: delivered.append(job.course_id),
        reports.append,
        queue="course-delivery",
        concurrency=2,
        starts_per_second=10000,
        now=lambda: datetime(2027, 1, 2, 9, tzinfo=timezone.utc),
    )

    results = worker.run_once()

    assert [result.outcome for result in results] == ["deadline_missed", "delivered"]
    assert delivered == ["python-201"]
    assert sorted(queue.acked) == ["expired", "later"]
    assert reports == results


def test_client_sends_required_queue_for_consume_and_ack():
    from unittest.mock import Mock
    from infrai import InfraiClient

    session = Mock()
    session.request.return_value.status_code = 200
    session.request.return_value.json.return_value = {"ok": True, "data": {}}
    client = InfraiClient(api_key="test-key", session=session)

    client.queue.consume(queue="course-delivery", max_messages=2, visibility_timeout=60)
    assert session.request.call_args.kwargs["json"] == {
        "queue": "course-delivery", "max_messages": 2, "visibility_timeout": 60,
    }
    client.queue.ack(queue="course-delivery", message_id="job-1")
    assert session.request.call_args.kwargs["json"] == {
        "queue": "course-delivery", "message_id": "job-1",
    }
