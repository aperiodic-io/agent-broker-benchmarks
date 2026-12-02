import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from matrix import SESSIONS, cases, markdown, save_plan, summarize


class Matrix(unittest.TestCase):
    def test_resume_requires_the_original_plan(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "run"
            plan = {"cases": [[1, "precog", 100]], "seed": 22, "runner_args": []}
            save_plan(path, plan, resume=False)
            save_plan(path, plan, resume=True)
            with self.assertRaisesRegex(ValueError, "original"):
                save_plan(path, {**plan, "seed": 23}, resume=True)

    def test_cases_cover_every_broker_and_stream_count_in_each_repetition(self):
        planned = cases(["precog", "iggy"], 3, 20261128)
        for repeat in range(1, 4):
            self.assertEqual(
                {(broker, streams) for number, broker, streams in planned if number == repeat},
                {(broker, streams) for broker in ("precog", "iggy") for streams in (100, 1000, 10000, 50000)},
            )
        self.assertEqual(planned, cases(["precog", "iggy"], 3, 20261128))

    def test_summary_reports_failures_and_never_uses_their_partial_results(self):
        def row(rate, **fields):
            return dict(broker="kafka", streams=100, result=dict(events_per_second=rate,
                        payload_mib_per_second=2, ack_latency_ms={"p99": 3}),
                        resources=[dict(steady=dict(anon_mib=10, charged_mib=15),
                                        cpu_cores_average=1, peak_mib=20)] * 3, **fields)
        result = summarize([row(10), row(20), row(1000, error="disk guard")])[0]
        self.assertEqual(result["successful"], 2)
        self.assertEqual(result["failed"], 1)
        self.assertEqual(result["events_per_second"], dict(median=15, min=10, max=20))

    def test_markdown_shows_failed_cells_without_a_rate(self):
        text = markdown([{"broker": "kafka", "streams": 100, "successful": 0, "failed": 1}])
        self.assertIn("| kafka | 100 | 0 (+1 failed) | — | — | — | — | — | — | — | — |", text)

    def test_episode_summary_shows_the_offered_rate_per_stream(self):
        row = dict(broker="precog", streams=100, result=dict(events_per_second=18858, payload_mib_per_second=2,
                   ack_latency_ms={"p99": 3}), resources=[dict(steady=dict(anon_mib=10, charged_mib=15),
                                                               cpu_cores_average=1, peak_mib=20)] * 3)
        cell = summarize([row])[0]
        self.assertAlmostEqual(cell["events_per_second_per_stream"]["median"], 188.58)
        text = markdown([cell])
        self.assertIn("| 188.58 |", text)
        self.assertIn("history-depth and saturation test", text)


def timed_row(sessions, p99, broker="precog", **fields):
    latency = dict(p50=p99 / 4, p99=p99, p999=p99 * 2, max=p99 * 3)
    result = dict(events_per_second=sessions * 0.12, events_per_second_per_session=0.12,
                  appends_per_second=sessions * 0.12, records_per_append=1.0, payload_mib_per_second=1,
                  stored_streams=sessions, client_cpu_cores=0.5, driver_heap_bytes_per_session=150,
                  scheduled_to_ack_ms=latency, append_to_ack_ms=dict(latency), scheduling_lag_ms=dict(latency),
                  lane_waits=0)
    if "client_limited" in fields:
        result["client_limited"] = fields.pop("client_limited")
    return dict(broker=broker, sessions=sessions, profile="agent-paced-v1", result=result,
                resources=[dict(steady=dict(anon_mib=10, charged_mib=15), cpu_cores_average=1, peak_mib=20)] * 3,
                **fields)


class Timed(unittest.TestCase):
    def test_sweep_covers_every_session_count(self):
        planned = cases(["precog"], 1, 3, SESSIONS)
        self.assertEqual(sorted(size for _, _, size in planned), sorted(SESSIONS))

    def test_every_run_with_numbers_is_reported_without_a_verdict(self):
        rows = [timed_row(1000, 5), timed_row(10000, 20), timed_row(50000, 800),
                timed_row(1000, 4, broker="nats"), timed_row(10000, 9, broker="nats", error="disk guard")]
        cells = {(c["broker"], c["sessions"]): c for c in summarize(rows)}
        self.assertEqual(cells[("precog", 50000)]["scheduled_to_ack_ms"]["p99"]["median"], 800)
        self.assertEqual((cells[("nats", 10000)]["successful"], cells[("nats", 10000)]["failed"]), (0, 1))
        text = markdown(list(cells.values()))
        self.assertNotIn("capacity", text.lower())
        self.assertIn("| precog | 50,000 | 1 |", text)
        self.assertIn("| nats | 10,000 | 0 (+1 failed) |", text)

    def test_rows_once_rejected_for_driver_lag_keep_their_numbers(self):
        rows = [timed_row(10000, 5, client_limited=True, error="driver scheduling lag")]
        cell = summarize(rows)[0]
        self.assertEqual((cell["successful"], cell["failed"], cell["readback_not_run"]), (1, 0, 1))
        self.assertIn("skipped readback", markdown([cell]))

    def test_timed_plans_record_their_profile(self):
        with TemporaryDirectory() as temp:
            path = Path(temp) / "run"
            plan = {"cases": [[1, "precog", 1000]], "seed": 22, "runner_args": [], "profile": "agent-paced-v1"}
            save_plan(path, plan, resume=False)
            with self.assertRaisesRegex(ValueError, "original"):
                save_plan(path, {**plan, "profile": "agent-burst-v1"}, resume=True)
