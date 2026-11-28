import unittest

from matrix import cases, summarize


class Matrix(unittest.TestCase):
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
