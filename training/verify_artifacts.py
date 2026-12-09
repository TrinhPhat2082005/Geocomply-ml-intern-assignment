import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / '.training_runtime'), str(ROOT)]
import nbformat
import numpy as np
import pandas as pd
from sklearn.metrics import accuracy_score, f1_score, precision_recall_curve, recall_score

ART = ROOT / 'training/artifacts'
METRICS = ['ACC', 'F1', 'FPR', 'Recall_attack']
def read_csv(path):
    return pd.read_csv(path, float_precision='round_trip')

raw = pd.read_csv(ROOT / 'data/sessions_train.csv', keep_default_na=False)
raw.insert(0, 'row_index', np.arange(len(raw)))
counts = raw.groupby('account_id')['label'].agg(['sum', 'size']).sort_index()
attack_ids = counts.index[2 * counts['sum'] > counts['size']].to_numpy()
benign_ids = counts.index[2 * counts['sum'] <= counts['size']].to_numpy()
assert len(attack_ids) == 6 and len(benign_ids) == 134
attack_order = np.random.default_rng(42).permutation(attack_ids)
account_roles = read_csv(ROOT / 'data/splits/account_repeated_811_v3.csv')
roles = read_csv(ART / 'splits/membership.csv')
split_summary = read_csv(ART / 'splits/split_summary.csv')
assert len(account_roles) == 140 * 5 and len(roles) == len(raw) * 5
for i in range(5):
    repeat = account_roles.loc[account_roles['round'].eq(i + 1)].set_index('account_id')
    assert repeat.index.is_unique and set(repeat.index) == set(counts.index)
    benign_order = np.random.default_rng(42 + i).permutation(benign_ids)
    expected_val = {attack_order[(i + 1) % 6], *benign_order[108:121]}
    expected_test = {attack_order[i], *benign_order[121:]}
    assert set(repeat.index[repeat['role'].eq('validation')]) == expected_val
    assert set(repeat.index[repeat['role'].eq('test')]) == expected_test
    assert repeat['role'].value_counts().to_dict() == {'train': 112, 'validation': 14, 'test': 14}
    part = roles.loc[roles['round'].eq(i + 1)]
    assert part['row_index'].is_unique and set(part['row_index']) == set(raw['row_index'])
    assert part.groupby('account_id')['role'].nunique().eq(1).all()
    for _, row in part.iterrows():
        assert repeat.loc[row['account_id'], 'role'] == row['role']
    state = json.loads((ART / f'preprocessing/fold_{i + 1}/preprocessing.json').read_text(encoding='utf-8'))
    train_ids = part.loc[part['role'].eq('train'), 'row_index']
    assert state['fit_rows'] == len(train_ids)
    for column in ['sensor_consistency', 'battery_level']:
        expected = pd.to_numeric(raw.loc[train_ids, column], errors='coerce').median()
        assert state['medians'][column] == expected

per_fold = read_csv(ART / 'evaluation/val_max_f1/per_fold_metrics.csv')
predictions = read_csv(ART / 'evaluation/val_max_f1/evaluation_predictions.csv')
summary = read_csv(ART / 'evaluation/val_max_f1/summary.csv')
assert len(per_fold) == 45 and len(summary) == 9
for (round_id, name, candidate), group in predictions.groupby(['round', 'model', 'candidate']):
    entry = per_fold.loc[per_fold['round'].eq(round_id) & per_fold['model'].eq(name)
                        & per_fold['candidate'].eq(candidate)].iloc[0]
    expected_ids = roles.loc[roles['round'].eq(round_id) & roles['role'].eq('test'), 'row_index']
    assert group['row_index'].is_unique and set(group['row_index']) == set(expected_ids)
    np.testing.assert_array_equal(raw.loc[group['row_index'], 'label'].to_numpy(), group['label'])
    np.testing.assert_array_equal((group['score'] >= group['threshold']).astype(int), group['prediction'])
    y, pred = group['label'], group['prediction']
    benign = y.eq(0)
    actual = {'ACC': accuracy_score(y, pred), 'F1': f1_score(y, pred),
              'FPR': float(pred.loc[benign].eq(1).mean()), 'Recall_attack': recall_score(y, pred)}
    for metric, value in actual.items():
        np.testing.assert_allclose(entry[metric], value, rtol=0, atol=1e-12)

for round_id in range(1, 6):
    with np.load(ART / f'scores/fold_{round_id}/validation_scores.npz') as scores:
        val_ids = roles.loc[roles['round'].eq(round_id) & roles['role'].eq('validation'), 'row_index']
        assert set(scores['row_index']) == set(val_ids)
        np.testing.assert_array_equal(raw.loc[scores['row_index'], 'label'].to_numpy(), scores['label'])
        for _, row in per_fold.loc[per_fold['round'].eq(round_id)].iterrows():
            score = scores[f'{row["model"]}__{row["candidate"]}']
            precision, recall, thresholds = precision_recall_curve(scores['label'], score)
            f1 = np.divide(2 * precision[:-1] * recall[:-1], precision[:-1] + recall[:-1],
                           out=np.zeros(len(thresholds)), where=(precision[:-1] + recall[:-1]) > 0)
            actual = f1_score(scores['label'], score >= row['threshold'])
            np.testing.assert_allclose(actual, f1.max(), rtol=0, atol=1e-12)
            np.testing.assert_allclose(actual, row['validation_F1'], rtol=0, atol=1e-12)
            assert row['threshold'] in thresholds

for _, row in summary.iterrows():
    part = per_fold.loc[per_fold['model'].eq(row['model']) & per_fold['candidate'].eq(row['candidate'])]
    assert len(part) == 5
    for metric in METRICS:
        np.testing.assert_allclose(row[metric], part[metric].mean(), rtol=0, atol=1e-12)
        np.testing.assert_allclose(row[f'{metric}_std'], part[metric].std(ddof=1), rtol=0, atol=1e-12)
ranked = summary.sort_values(['F1', 'Recall_attack', 'model', 'candidate'], ascending=[False, False, True, True])
selection = json.loads((ART / 'evaluation/val_max_f1/selected_config.json').read_text(encoding='utf-8'))
assert (selection['model'], selection['candidate']) == (ranked.iloc[0]['model'], ranked.iloc[0]['candidate'])
policy = json.loads((ROOT / 'training/evaluation_protocol.json').read_text(encoding='utf-8'))
assert policy['status'] == 'accepted' and not policy['independent_final_test_available']
for name, digest in policy['sha256'].items():
    assert hashlib.sha256((ROOT / name).read_bytes()).hexdigest() == digest
notebook = nbformat.read(ROOT / 'training/training.ipynb', as_version=4)
nbformat.validate(notebook)
assert len(notebook.cells) >= 6
assert all(c.execution_count is not None and not any(o.output_type == 'error' for o in c.outputs)
           for c in notebook.cells if c.cell_type == 'code')
report = {'status': 'passed', 'fits': 45, 'thresholds_checked': 45,
          'account_and_row_membership_reproduced': True, 'no_account_overlap_within_round': True,
          'all_four_metrics_recomputed': True, 'validation_thresholds_checked_against_sklearn': True,
          'training_only_medians_checked': True, 'selection_and_protocol_hashes_checked': True}
(ART / 'metadata/verification.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
print(json.dumps(report, indent=2))
print('SPLITS:')
print(split_summary.to_string(index=False))
print('MEAN TEST METRICS:')
print(summary.to_string(index=False))
print('SELECTED PER ROUND:')
print(per_fold.loc[per_fold['model'].eq(selection['model']) & per_fold['candidate'].eq(selection['candidate']),
                   ['round', 'model', 'candidate', *METRICS, 'threshold']].to_string(index=False))


# Validate both accepted threshold methods and all retained model files.
manifest = json.loads((ART / 'models/manifest.json').read_text(encoding='utf-8'))
assert len(manifest['models']) == manifest['model_count'] == 45
assert set(policy['threshold_methods']) == {'validation_max_F1', 'train_quantile_0p995'}
train_quantile = read_csv(ART / 'evaluation/train_quantile/per_fold_metrics.csv')
for entry in manifest['models']:
    model_path = ART / 'models' / entry['model_file']
    assert hashlib.sha256(model_path.read_bytes()).hexdigest() == entry['model_sha256']
    assert set(entry['thresholds']) == {'validation_max_F1', 'train_quantile_0p995'}
    with np.load(ART / 'models' / entry['train_scores_file']) as saved_scores:
        score = saved_scores[f'{entry["model"]}__{entry["candidate"]}']
        threshold = float(np.quantile(score[saved_scores['label'] == 0], 0.995, method='linear'))
        assert threshold == entry['thresholds']['train_quantile_0p995']
    row = train_quantile.loc[train_quantile['round'].eq(entry['round']) & train_quantile['model'].eq(entry['model'])
                             & train_quantile['candidate'].eq(entry['candidate'])].iloc[0]
    assert row['threshold'] == threshold
train_predictions = read_csv(ART / 'evaluation/train_quantile/evaluation_predictions.csv')
for (round_id, name, candidate), part in train_predictions.groupby(['round', 'model', 'candidate']):
    row = train_quantile.loc[train_quantile['round'].eq(round_id) & train_quantile['model'].eq(name)
                            & train_quantile['candidate'].eq(candidate)].iloc[0]
    y, pred = part['label'], part['prediction']
    computed = {'ACC': accuracy_score(y, pred), 'F1': f1_score(y, pred),
                'FPR': pred.loc[y.eq(0)].eq(1).mean(), 'Recall_attack': recall_score(y, pred)}
    for key, value in computed.items():
        np.testing.assert_allclose(row[key], value, rtol=0, atol=1e-12)
train_summary = read_csv(ART / 'evaluation/train_quantile/summary.csv')
for _, row in train_summary.iterrows():
    part = train_quantile.loc[train_quantile['model'].eq(row['model']) & train_quantile['candidate'].eq(row['candidate'])]
    for key in METRICS:
        np.testing.assert_allclose(row[key], part[key].mean(), rtol=0, atol=1e-12)
        np.testing.assert_allclose(row[f'{key}_std'], part[key].std(ddof=1), rtol=0, atol=1e-12)
print('Both accepted threshold methods, 45 saved-model hashes and train thresholds verified.')
