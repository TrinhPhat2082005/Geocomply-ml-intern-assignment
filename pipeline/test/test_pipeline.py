"""Inference parity, model boundary, malformed records and resumable streaming."""

import csv
import dataclasses
import hashlib
import json
import tempfile
import unittest
import io
import threading
import time
from contextlib import redirect_stderr
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

from pipeline.src.config import load_settings
from pipeline.src.features import FeatureBuilder
from pipeline.src.model import ModelModule
from pipeline.src.runner import run_stream
from pipeline.src.service import ScoringService
from pipeline.src.sink import JsonlSink
from pipeline.src.source import read_records, source_identity
from pipeline.src.source import SourceRecord
from pipeline.src.clock import EventSchedule
from pipeline.test.virtual import run_virtual
from pipeline.test.evaluate import audit_outputs
from utils.filter import CATEGORICAL_COLUMNS, FEATURE_COLUMNS, NUMERIC_SOURCE_COLUMNS, SessionFeatureExtractor

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / 'pipeline/config.json'


class RecordingBackend:
    def __init__(self, score=0.25):
        self.score = score
        self.calls = []

    def predict_scores(self, features):
        self.calls.append(features.copy())
        if features['handshake_ms'].eq(-99).any():
            raise ValueError('Unsupported synthetic row')
        return np.full(len(features), self.score)


class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.settings = load_settings(CONFIG)
        cls.builder = FeatureBuilder(cls.settings.preprocessing_path, cls.settings.numeric_defaults_path)
        cls.service = ScoringService.load(CONFIG)
        cls.raw = pd.read_csv(ROOT / 'data/sessions_train.csv', dtype='string', keep_default_na=False)
        cls.output_dir = ROOT / 'pipeline/output'
        cls.output_dir.mkdir(parents=True, exist_ok=True)

    def temporary(self):
        manager = tempfile.TemporaryDirectory(prefix='pipeline_test_', dir=self.output_dir)
        self.addCleanup(manager.cleanup)
        return Path(manager.name)

    def stub_service(self, backend=None):
        backend = backend or RecordingBackend()
        return ScoringService(self.settings, self.builder, ModelModule(backend)), backend

    def test_partial_record_has_full_schema_saved_defaults_and_structural_zeros(self):
        frame = self.builder.transform([{'session_id': 'missing'}])
        self.assertEqual(list(frame.columns), list(FEATURE_COLUMNS))
        row = frame.iloc[0]
        self.assertEqual(row['sensor_consistency'], self.builder.extractor.medians_['sensor_consistency'])
        self.assertEqual(row['battery_level'], self.builder.extractor.medians_['battery_level'])
        self.assertEqual(row['missing_sensor_consist'], 1)
        for column, expected in self.builder.numeric_defaults.items():
            self.assertEqual(row[column], expected)
        other = [c for c in FEATURE_COLUMNS if c not in {*NUMERIC_SOURCE_COLUMNS, 'missing_sensor_consist'}]
        self.assertTrue(row[other].eq(0).all())
        self.assertTrue(np.isfinite(frame.to_numpy(dtype='float64')).all())
        self.assertTrue(all(frame[c].dtype.name == 'category' for c in CATEGORICAL_COLUMNS))

    def test_complex_runtime_values_preserve_complete_sensors_and_known_permissions(self):
        record = {'session_id': 'broken', 'event_ts': '', 'handshake_ms': 'N/A', 'retry_count': '-',
                  'sensor_consistency': 'invalid', 'battery_level': float('inf'), 'noise_a': '-Infinity',
                  'client_ua': 'invalid', 'sensor_payload': '{"gyro":{"mean":1,"var":2},"accel":{"mean":-2,"var":0.5,"n":9}',
                  'granted_permissions': 'camera;future.permission;camera', 'connection_type': 'unknown',
                  'os_family': 'future_os', 'app_build_channel': None}
        row = self.builder.transform([record]).iloc[0]
        self.assertEqual([row['has_accel'], row['accel_mean'], row['accel_var'], row['accel_n']], [1, -2, 0.5, 9])
        self.assertEqual([row['has_gyro'], row['gyro_mean'], row['gyro_var'], row['gyro_n']], [0, 0, 0, 0])
        self.assertEqual(row['has_camera'], 1)
        self.assertEqual(row['permission_code_sum'], self.builder.extractor.permission_codes_['camera'])
        self.assertEqual([row['connection_type'], row['os_family'], row['app_build_channel']], [3, 0, 0])
        for column in ['retry_count', 'handshake_ms', 'noise_a']:
            self.assertEqual(row[column], self.builder.numeric_defaults[column])
        self.assertEqual([row['day_of_week'], row['ver_idx_0']], [0, 0])
        self.assertEqual(row['missing_sensor_consist'], 1)

    def test_numeric_default_change_invalidates_checkpoint_and_hash(self):
        folder = self.temporary()
        config = json.loads(CONFIG.read_text(encoding='utf-8'))
        defaults = json.loads(self.settings.numeric_defaults_path.read_text(encoding='utf-8'))
        defaults['defaults']['handshake_ms']['value'] += 1
        changed_defaults = folder / 'numeric_defaults.json'
        changed_defaults.write_text(json.dumps(defaults), encoding='utf-8')
        config.update(model_path=str(self.settings.model_path),
                      preprocessing_path=str(self.settings.preprocessing_path),
                      numeric_defaults_path=str(changed_defaults))
        changed_config = folder / 'config.json'
        changed_config.write_text(json.dumps(config), encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'numeric_defaults artifact SHA-256 mismatch'):
            load_settings(changed_config)
        config['numeric_defaults_sha256'] = hashlib.sha256(changed_defaults.read_bytes()).hexdigest()
        changed_config.write_text(json.dumps(config), encoding='utf-8')
        changed_service = ScoringService.load(changed_config)
        self.assertNotEqual(changed_service.settings.fingerprint, self.settings.fingerprint)
        source, output, errors, checkpoint = [folder / n for n in ['input.jsonl', 'out.jsonl', 'err.jsonl', 'checkpoint.json']]
        source.write_text('{"session_id":"a"}\n', encoding='utf-8')
        service, _ = self.stub_service()
        run_stream(service, source, output, errors, checkpoint=checkpoint)
        with self.assertRaisesRegex(ValueError, 'Checkpoint does not match'):
            run_stream(changed_service, source, output, errors, checkpoint=checkpoint, resume=True)

    def test_invalid_numeric_values_use_defaults_but_real_zeros_are_preserved(self):
        records = []
        for bad in [None, '', 'N/A', 'not-a-number', float('nan'), float('inf'), float('-inf')]:
            records.append({'session_id': 'bad', **{c: bad for c in NUMERIC_SOURCE_COLUMNS}})
        records.append({'session_id': 'zero', **{c: 0 for c in NUMERIC_SOURCE_COLUMNS}})
        features = self.builder.transform(records)
        for column, expected in self.builder.numeric_defaults.items():
            np.testing.assert_allclose(features.iloc[:-1][column].astype(float), expected, rtol=0, atol=1e-12)
        self.assertTrue(features.iloc[:-1]['missing_sensor_consist'].eq(1).all())
        self.assertTrue(features.iloc[-1][list(NUMERIC_SOURCE_COLUMNS)].eq(0).all())
        self.assertEqual(features.iloc[-1]['missing_sensor_consist'], 0)

    def test_numeric_defaults_require_the_matching_preprocessing(self):
        path = self.temporary() / 'defaults.json'
        state = json.loads(self.settings.numeric_defaults_path.read_text(encoding='utf-8'))
        state['preprocessing_sha256'] = 'wrong'
        path.write_text(json.dumps(state), encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'do not match'):
            FeatureBuilder(self.settings.preprocessing_path, path)

    def test_normal_rows_match_training_extractor_and_cached_predictions(self):
        with np.load(self.settings.model_path.parent / 'train_scores.npz') as saved:
            row_indices = saved['row_index'][:30]
            expected_scores = saved['score'][:30].copy()
        frame = self.raw.iloc[row_indices].reset_index(drop=True)
        original = SessionFeatureExtractor.load(self.settings.preprocessing_path).transform(frame)
        runtime = self.builder.transform(frame.to_dict(orient='records'))
        # pandas nullable Float64 versus NumPy float64 is allowed by the model contract.
        pd.testing.assert_frame_equal(original, runtime, check_dtype=False)
        for column in CATEGORICAL_COLUMNS:
            self.assertEqual(original[column].dtype, runtime[column].dtype)
        np.testing.assert_allclose(self.service.model.predict(runtime), expected_scores, rtol=0, atol=1e-12)

    def test_custom_model_factory_receives_only_full_features(self):
        backend = RecordingBackend(0.4)
        factory = unittest.mock.Mock(return_value=backend)
        settings = dataclasses.replace(self.settings, model_factory='custom_architecture:load', model_options={'setting': 3})
        with patch('pipeline.src.model.importlib.import_module', return_value=SimpleNamespace(load=factory)):
            model = ModelModule.load(settings)
        factory.assert_called_once_with(settings.model_path, setting=3)
        frame = self.builder.transform([{'session_id': 'custom', 'account_id': 'not_a_feature'}])
        np.testing.assert_allclose(model.predict(frame.loc[:, list(FEATURE_COLUMNS)[::-1]]), [0.4])
        self.assertEqual(list(backend.calls[0].columns), list(FEATURE_COLUMNS))
        self.assertNotIn('account_id', backend.calls[0])

    def test_model_rejects_incomplete_schema_and_invalid_scores(self):
        frame = self.builder.transform([{'session_id': 'valid'}])
        with self.assertRaisesRegex(ValueError, '67-feature'):
            ModelModule(RecordingBackend()).predict(frame.drop(columns=['retry_count']))
        with self.assertRaisesRegex(ValueError, '67-feature'):
            ModelModule(RecordingBackend()).predict(frame.assign(label=0))
        with self.assertRaisesRegex(ValueError, 'finite risk score'):
            ModelModule(RecordingBackend(float('nan'))).predict(frame)
        with self.assertRaisesRegex(ValueError, 'finite risk score'):
            ModelModule(RecordingBackend(1.1)).predict(frame)

    def test_empty_input_does_not_call_backend(self):
        model = ModelModule(RecordingBackend())
        self.assertEqual(model.predict(self.builder.transform([])).shape, (0,))
        self.assertEqual(model.backend.calls, [])

    def test_one_bad_prediction_does_not_discard_neighbors(self):
        service, backend = self.stub_service()
        result = service.score_records([{'session_id': 'a'}, {'session_id': 'bad', 'handshake_ms': -99}, {'session_id': 'b'}])
        self.assertEqual([r['status'] for r in result], ['ok', 'error', 'ok'])
        self.assertEqual([result[i]['risk_score'] for i in [0, 2]], [0.25, 0.25])

    def test_jsonl_errors_continue_and_checkpoint_resume_rolls_back_tail(self):
        folder = self.temporary()
        source, output, errors, checkpoint = [folder / name for name in ['input.jsonl', 'scores.jsonl', 'errors.jsonl', 'checkpoint.json']]
        source.write_text('{"session_id":"a"}\n{bad json}\n{"session_id":"b"}\n[]\n{}\n', encoding='utf-8')
        service, _ = self.stub_service()
        summary = run_stream(service, source, output, errors, queue_size=8, checkpoint=checkpoint)
        self.assertEqual((summary['records'], summary['scored'], summary['errors']), (5, 2, 3))
        self.assertLessEqual(summary['queue_peak_observed'], 8)
        committed_output, committed_errors = output.read_bytes(), errors.read_bytes()
        with output.open('ab') as handle:
            handle.write(b'{"uncommitted":true}\n')
        with errors.open('ab') as handle:
            handle.write(b'bad tail')
        resumed = run_stream(service, source, output, errors, checkpoint=checkpoint, resume=True)
        self.assertEqual(resumed['processed_this_run'], 0)
        self.assertEqual(output.read_bytes(), committed_output)
        self.assertEqual(errors.read_bytes(), committed_errors)
        self.assertEqual([json.loads(s)['source_sequence'] for s in output.read_text().splitlines()], [1, 3])

    def test_csv_resume_seeks_after_committed_multiline_record(self):
        folder = self.temporary()
        source, output, errors, checkpoint = [folder / name for name in ['input.csv', 'scores.jsonl', 'errors.jsonl', 'checkpoint.json']]
        with source.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['session_id', 'sensor_payload'])
            writer.writeheader()
            for i in range(4):
                writer.writerow({'session_id': f's_{i}', 'sensor_payload': '{\n"accel":{"mean":1,"var":2,"n":3}\n}'})
        service, _ = self.stub_service()
        identity = {'source': source_identity(source, 'csv'), 'model_config': service.settings.fingerprint,
                    'output': str(output.resolve()), 'errors': str(errors.resolve()),
                    'arrival_mode': 'event', 'replay_speed': 1.0, 'selection': None}
        sink = JsonlSink(output, errors, checkpoint, identity)
        records = iter(read_records(source, 'csv'))
        first = [next(records), next(records)]
        results = service.score_records([r.payload for r in first])
        for result, record in zip(results, first):
            result['source_sequence'] = record.sequence
            sink.commit([result], record)
        sink.close()
        records.close()
        resumed = run_stream(service, source, output, errors, checkpoint=checkpoint, resume=True)
        self.assertEqual(resumed['processed_this_run'], 2)
        self.assertEqual(resumed['total_committed'], 4)
        self.assertEqual([json.loads(line)['session_id'] for line in output.read_text().splitlines()], ['s_0', 's_1', 's_2', 's_3'])

    def test_resume_rejects_different_model_config(self):
        folder = self.temporary()
        source, output, errors, checkpoint = [folder / name for name in ['input.jsonl', 'scores.jsonl', 'errors.jsonl', 'checkpoint.json']]
        source.write_text('{"session_id":"a"}\n', encoding='utf-8')
        service, _ = self.stub_service()
        run_stream(service, source, output, errors, checkpoint=checkpoint)
        changed = ScoringService(dataclasses.replace(service.settings, fingerprint='changed'), service.features, service.model)
        with self.assertRaisesRegex(ValueError, 'Checkpoint does not match'):
            run_stream(changed, source, output, errors, checkpoint=checkpoint, resume=True)

    def test_output_cannot_overwrite_input(self):
        folder = self.temporary()
        source = folder / 'input.jsonl'
        source.write_text('{"session_id":"a"}\n', encoding='utf-8')
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        service, _ = self.stub_service()
        with self.assertRaisesRegex(ValueError, 'must not overwrite'):
            run_stream(service, source, source, folder / 'errors.jsonl')
        self.assertEqual(hashlib.sha256(source.read_bytes()).hexdigest(), before)

    def test_worker_predicts_one_flow_per_call(self):
        folder = self.temporary()
        source = folder / 'input.jsonl'
        source.write_text(''.join(json.dumps({'session_id': str(i)}) + '\n' for i in range(3)), encoding='utf-8')
        service, backend = self.stub_service()
        summary = run_stream(service, source, folder / 'scores.jsonl', folder / 'errors.jsonl',
                             queue_size=8)
        self.assertEqual(summary['scored'], 3)
        self.assertEqual([len(frame) for frame in backend.calls], [1, 1, 1])

    def test_missing_metadata_preserves_real_zero_and_structural_absence(self):
        record = self.raw.iloc[0].to_dict()
        record.update(handshake_ms=0, battery_level='N/A', sensor_consistency='', event_ts='',
                      client_ua='bad', sensor_payload='{"gyro":{"mean":1}}', os_family='future_os')
        frame, missing = self.builder.transform_one(record)
        self.assertEqual(len(frame.columns), 67)
        self.assertEqual(frame.iloc[0]['missing_sensor_consist'], 1)
        self.assertNotIn('handshake_ms', missing)
        self.assertNotIn('accel_mean', missing)
        self.assertTrue({'battery_level','sensor_consistency','day_of_week','quarter_of_year',
                         'ver_idx_0','ver_idx_1','ver_idx_2','gyro_mean','gyro_var','gyro_n','os_family'} <= set(missing))
        self.assertEqual(len(missing), len(set(missing)))

    def test_queue_full_archives_only_rejected_flow_and_recovers_without_restart(self):
        folder = self.temporary()
        source = folder / 'input.jsonl'
        source.write_text(''.join(json.dumps({'session_id': str(i)}) + '\n' for i in range(1,5)), encoding='utf-8')
        records = list(read_records(source, 'jsonl'))
        entered, release, second = threading.Event(), threading.Event(), threading.Event()

        class BlockingBackend(RecordingBackend):
            def predict_scores(self, features):
                if not self.calls:
                    entered.set()
                    if not release.wait(5):
                        raise AssertionError('Producer failed to release worker')
                result = super().predict_scores(features)
                if len(self.calls) == 2:
                    second.set()
                return result

        service, backend = self.stub_service(BlockingBackend())
        errors = folder / 'errors.jsonl'

        def stream():
            yield records[0]
            self.assertTrue(entered.wait(5))
            yield records[1]
            yield records[2]
            # put_nowait for record 3 has rejected and durably archived it.
            archived = [json.loads(line) for line in errors.read_text(encoding='utf-8').splitlines()]
            self.assertEqual([r['source_sequence'] for r in archived], [3])
            release.set()
            self.assertTrue(second.wait(5))
            yield records[3]

        warning = io.StringIO()
        with redirect_stderr(warning):
            result = run_stream(service, source, folder / 'scores.jsonl', errors, queue_size=1,
                                checkpoint=folder / 'checkpoint.json', records=stream(), arrival_mode='burst')
        self.assertEqual((result['scored'], result['errors']), (3,1))
        self.assertEqual(result['error_types'], {'queue_full': 1})
        self.assertIn('queue_full', warning.getvalue())
        self.assertEqual([len(frame) for frame in backend.calls], [1,1,1])
        rejected = json.loads(errors.read_text(encoding='utf-8'))
        self.assertEqual(rejected['raw_flow'], records[2].payload)
        self.assertIsNone(rejected['risk_score'])
        self.assertIsNone(rejected['data_missing'])
        self.assertEqual(json.loads((folder / 'checkpoint.json').read_text())['state']['sequence'], 4)
        self.assertTrue(audit_outputs(source, folder, self.settings.threshold)['passed'])

    def test_checkpoint_out_of_order_ack_survives_restart_without_skip_or_duplicate(self):
        folder = self.temporary()
        source = folder / 'input.jsonl'
        source.write_text(''.join(json.dumps({'session_id': str(i)}) + '\n' for i in range(1,5)), encoding='utf-8')
        records = list(read_records(source, 'jsonl'))
        output, errors, checkpoint = [folder / n for n in ('scores.jsonl','errors.jsonl','checkpoint.json')]
        identity = {'test': 'out-of-order'}
        sink = JsonlSink(output, errors, checkpoint, identity)
        sink.commit([self.service.error(records[2].payload, 'full', type_error='queue_full')], records[2])
        self.assertEqual(sink.state['sequence'], 0)
        sink.close()
        with errors.open('ab') as handle:
            handle.write(b'uncommitted tail')
        sink = JsonlSink(output, errors, checkpoint, identity, resume=True)
        self.assertTrue(sink.is_completed(3))
        for index in (0,1,3):
            sink.commit([{'status':'ok', 'session_id':str(index+1)}], records[index])
        self.assertEqual(sink.state['sequence'], 4)
        self.assertEqual(sink.state['records'], 4)
        self.assertEqual(sink.pending, [])
        sink.close()
        self.assertEqual(len(errors.read_text(encoding='utf-8').splitlines()),1)

    def test_model_and_transform_exception_keep_raw_flow_and_continue(self):
        service, _ = self.stub_service()
        raw = {'session_id':'bad','handshake_ms':-99}
        result, _ = service.score_one(raw)
        self.assertEqual(result['type_error'], 'Can_not_detect')
        self.assertEqual(result['stage'], 'inference')
        self.assertEqual(result['raw_flow'], raw)
        self.assertIsNotNone(result['data_missing'])
        with patch.object(self.builder, 'transform_one', side_effect=RuntimeError('injected transform fault')):
            result, _ = service.score_one({'session_id':'transform-bad'})
        self.assertEqual(result['stage'], 'transform')
        self.assertEqual(service.score_one({'session_id':'next'})[0]['status'], 'ok')

    def test_storage_failure_is_not_acknowledged_as_success(self):
        folder = self.temporary()
        source = folder / 'input.jsonl'
        source.write_text('{"session_id":"a"}\n', encoding='utf-8')
        service, _ = self.stub_service()
        with patch.object(JsonlSink, 'commit', side_effect=OSError('injected disk failure')):
            with self.assertRaisesRegex(OSError, 'injected disk failure'):
                run_stream(service, source, folder/'scores.jsonl', folder/'errors.jsonl')

    def test_virtual_clock_does_not_turn_idle_gaps_into_a_burst(self):
        folder = self.temporary()
        source = folder / 'input.jsonl'
        source.write_text(''.join(json.dumps({'session_id':str(i), 'event_ts':f'2026-01-0{i+1}T00:00:00Z'})+'\n'
                                  for i in range(3)), encoding='utf-8')
        service, _ = self.stub_service()
        started = time.perf_counter()
        result = run_virtual(service, source, folder, queue_size=1, progress_every=0)
        self.assertLess(time.perf_counter() - started, 5)
        self.assertEqual((result['scored'],result.get('errors',0)), (3,0))
        self.assertEqual(result['logical_span_seconds'], 172800)
        self.assertEqual(result['queue_peak_observed'], 0)
        self.assertEqual(result['latency']['queue_wait_ms']['max'], 0)


    def test_missing_timestamps_keep_previous_schedule_without_rewriting_raw(self):
        schedule = EventSchedule()
        first = SourceRecord(1,0,1,{'event_ts':'2026-01-01T00:00:00Z'})
        missing = SourceRecord(2,0,2,{'event_ts':''})
        self.assertEqual(schedule.due(first),0)
        self.assertEqual(schedule.due(missing),0)
        self.assertEqual(missing.payload['event_ts'],'')
        self.assertEqual(schedule.invalid_timestamps,1)




if __name__ == '__main__':
    unittest.main()
