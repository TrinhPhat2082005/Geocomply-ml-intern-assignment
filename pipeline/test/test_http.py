"""Real HTTP integration: independent admission, retry dedup, overflow and faults."""

import csv
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import numpy as np

from pipeline.src.config import load_settings
from pipeline.src.features import FeatureBuilder
from pipeline.src.http_server import HTTPRun, make_server
from pipeline.src.model import ModelModule
from pipeline.src.service import ScoringService
from pipeline.test.http_replay import prepare_segment, request_json


ROOT = Path(__file__).resolve().parents[2]


class Backend:
    def __init__(self):
        self.calls = 0
    def predict_scores(self, features):
        self.calls += 1
        return np.full(len(features), .4)


class HTTPTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.settings = load_settings(ROOT/'pipeline/config.json')
        cls.features = FeatureBuilder(cls.settings.preprocessing_path, cls.settings.numeric_defaults_path)

    def temporary(self):
        parent = ROOT/'pipeline/output'
        parent.mkdir(parents=True, exist_ok=True)
        manager = tempfile.TemporaryDirectory(prefix='http_test_', dir=parent)
        self.addCleanup(manager.cleanup)
        return Path(manager.name)

    def launch(self, backend=None, queue_size=1024):
        folder = self.temporary()
        backend = backend or Backend()
        service = ScoringService(self.settings, self.features, ModelModule(backend))
        app = HTTPRun(service, folder, queue_size=queue_size)
        server = make_server(app, port=0)
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval':.02}, daemon=True)
        thread.start()
        def close():
            server.shutdown()
            thread.join(timeout=5)
            server.server_close()
            app.close()
        self.addCleanup(close)
        return app, f'http://127.0.0.1:{server.server_port}', folder, backend

    def envelope(self, app, sequence, raw):
        return {'run_id':app.run_id, 'sequence':sequence, 'raw_flow':raw}

    def completed(self, app, endpoint, count):
        request_json(endpoint, '/finish', {'run_id':app.run_id,'expected':count})
        self.assertTrue(app.done.wait(5), app.status())
        self.assertEqual(request_json(endpoint, '/status')['status'],'completed')

    def test_http_bad_flow_is_archived_and_next_flow_is_scored(self):
        app, endpoint, folder, backend = self.launch()
        for sequence, raw in enumerate(({'session_id':'a'}, {}, {'session_id':'c'}), start=1):
            self.assertEqual(request_json(endpoint,'/sessions',self.envelope(app,sequence,raw))['status'],'queued')
        self.completed(app, endpoint, 3)
        scores = [json.loads(line) for line in (folder/'scores.jsonl').read_text(encoding='utf-8').splitlines()]
        error = json.loads((folder/'errors.jsonl').read_text(encoding='utf-8'))
        self.assertEqual([r['session_id'] for r in scores],['a','c'])
        self.assertEqual(error['type_error'],'Can_not_detect')
        self.assertEqual(error['raw_flow'],{})
        self.assertIsNone(error['risk_score'])
        self.assertEqual(backend.calls,2)

    def test_http_overflow_dedup_and_recovery_while_worker_is_busy(self):
        entered, release, second = threading.Event(), threading.Event(), threading.Event()
        class Blocked(Backend):
            def predict_scores(self, features):
                if not self.calls:
                    entered.set()
                    if not release.wait(5):
                        raise RuntimeError('Test did not release worker')
                result = super().predict_scores(features)
                if self.calls == 2:
                    second.set()
                return result
        backend = Blocked()
        app, endpoint, folder, _ = self.launch(backend, queue_size=1)
        self.addCleanup(release.set)
        first = self.envelope(app,1,{'session_id':'one'})
        started = time.perf_counter()
        ack = request_json(endpoint,'/sessions',first)
        self.assertLess(time.perf_counter()-started,1)
        self.assertEqual(ack['status'],'queued')
        self.assertTrue(entered.wait(2))
        self.assertTrue(request_json(endpoint,'/sessions',first)['duplicate'])
        self.assertEqual(request_json(endpoint,'/sessions',self.envelope(app,2,{'session_id':'two'}))['status'],'queued')
        rejected = self.envelope(app,3,{'session_id':'three'})
        self.assertEqual(request_json(endpoint,'/sessions',rejected)['status'],'queue_full')
        release.set()
        self.assertTrue(second.wait(3))
        # A new flow is admitted after recovery; retrying the archived flow does
        # not silently score it a second time or duplicate its error archive.
        self.assertTrue(request_json(endpoint,'/sessions',rejected)['duplicate'])
        self.assertEqual(request_json(endpoint,'/sessions',self.envelope(app,4,{'session_id':'four'}))['status'],'queued')
        self.completed(app,endpoint,4)
        self.assertEqual(backend.calls,3)
        error = json.loads((folder/'errors.jsonl').read_text(encoding='utf-8'))
        self.assertEqual((error['source_sequence'],error['type_error']),(3,'queue_full'))
        self.assertEqual(app.sink.state['sequence'],4)

    def test_http_conflicting_retry_and_incomplete_finish_are_rejected(self):
        app, endpoint, _, _ = self.launch()
        first = self.envelope(app,1,{'session_id':'one'})
        request_json(endpoint,'/sessions',first)
        with self.assertRaisesRegex(ValueError,'Conflicting payload'):
            request_json(endpoint,'/sessions',self.envelope(app,1,{'session_id':'changed'}))
        with self.assertRaisesRegex(ValueError,'incomplete'):
            request_json(endpoint,'/finish',{'run_id':app.run_id,'expected':2})
        self.completed(app,endpoint,1)

    def test_http_malformed_request_does_not_kill_ingress(self):
        app, endpoint, _, _ = self.launch()
        request = Request(endpoint+'/sessions',data=b'{broken',headers={'Content-Type':'application/json'})
        with self.assertRaises(HTTPError) as result:
            urlopen(request,timeout=2)
        self.assertEqual(result.exception.code,400)
        self.assertEqual(request_json(endpoint,'/health')['received'],0)
        request_json(endpoint,'/sessions',self.envelope(app,1,{'session_id':'valid-after-bad-request'}))
        self.completed(app,endpoint,1)

    def test_prepare_many_original_flows_caps_only_schedule_not_raw_timestamps(self):
        folder = self.temporary()
        source = folder/'input.csv'
        source.write_text('session_id,event_ts\na,2026-01-01T00:00:00Z\nb,2026-01-01T00:00:00.050Z\n'
                          'c,2026-01-01T00:10:00Z\nd,2026-01-02T00:00:00Z\n',encoding='utf-8')
        chosen, due, selection = prepare_segment(source,folder/'demo',count=3,gap_cap_seconds=.1)
        self.assertEqual([r.payload['session_id'] for r in chosen],['a','b','c'])
        np.testing.assert_allclose(due,[0,.05,.15])
        self.assertEqual(selection['original_span_seconds'],600)
        self.assertEqual(selection['gaps_capped'],1)
        with (folder/'demo/replay_segment.csv').open(newline='') as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(rows[2]['event_ts'],'2026-01-01T00:10:00Z')
        _, exact, _ = prepare_segment(source,folder/'exact',count=3,gap_cap_seconds=0)
        np.testing.assert_allclose(exact,[0,.05,600])


if __name__ == '__main__':
    unittest.main()
