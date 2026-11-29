import io
import json
import struct
import unittest

from robust_segments import audit_segments


class RobustSegments(unittest.TestCase):
    def test_checks_physical_records_separately_from_offsets(self):
        payload = json.dumps({"schema": "agent-episode-v1", "stream": 0, "seq": 0}).encode()
        def record(offset):
            return struct.pack(">QIIII", offset, len(payload), 0, 0, len(payload)) + payload
        audit = audit_segments([io.BytesIO(record(0) + record(2))])
        self.assertEqual(audit["physical_records"], 2)
        self.assertEqual(audit["unique_agent_events"], 1)
        self.assertEqual(audit["duplicate_records"], 1)
        self.assertEqual(audit["unused_offsets"], 1)
