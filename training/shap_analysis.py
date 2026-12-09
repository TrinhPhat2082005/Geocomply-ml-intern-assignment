"""Tree SHAP for the four strongest configurations on held-out account samples."""

from __future__ import annotations

import hashlib
import json
from importlib.metadata import version
from pathlib import Path

import joblib
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import shap
from sklearn.model_selection import train_test_split
from threadpoolctl import threadpool_limits
from xgboost import DMatrix, XGBClassifier

from utils.filter import CATEGORICAL_COLUMNS, FEATURE_COLUMNS, SessionFeatureExtractor

CONFIGURATIONS = [
    ('RF', 'simple', 'RF simple', 'depth=8, min leaf=5'),
    ('RF', 'flexible', 'RF flexible', 'depth=16, min leaf=2'),
    ('RF', 'baseline', 'RF baseline', 'depth=12, min leaf=2'),
    ('XGBoost', 'simple', 'XGBoost simple', 'depth=3, min child weight=8'),
]


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _explain(model, name: str, features: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray, str]:
    """Return signed contributions on the 67 original features, bias and raw score."""
    if name == 'RF':
        encoder, forest = model.named_steps['encode'], model.named_steps['model']
        encoded = encoder.transform(features)
        explainer = shap.TreeExplainer(forest, feature_perturbation='tree_path_dependent', model_output='raw')
        values = explainer.shap_values(encoded, check_additivity=True)
        class_index = int(np.flatnonzero(forest.classes_ == 1)[0])
        if isinstance(values, list):
            values = values[class_index]
        else:
            values = np.asarray(values)
            if values.ndim == 3:
                values = values[:, :, class_index]
        expected = float(np.asarray(explainer.expected_value)[class_index])
        categories = encoder.named_transformers_['categorical'].categories_
        mapping = [column for column, cats in zip(CATEGORICAL_COLUMNS, categories) for _ in cats]
        mapping += [column for column in FEATURE_COLUMNS if column not in CATEGORICAL_COLUMNS]
        assert len(mapping) == values.shape[1] == encoded.shape[1]
        actual_names = encoder.get_feature_names_out()
        assert all(actual_names[i].startswith(column + '_') if column in CATEGORICAL_COLUMNS
                   else actual_names[i] == column for i, column in enumerate(mapping))
        grouped = np.zeros((len(features), len(FEATURE_COLUMNS)), dtype='float64')
        for i, column in enumerate(mapping):
            grouped[:, FEATURE_COLUMNS.index(column)] += values[:, i]
        bias = np.full(len(features), expected, dtype='float64')
        score = model.predict_proba(features)[:, 1].astype('float64')
        np.testing.assert_allclose(grouped.sum(axis=1) + bias, score, rtol=0, atol=1e-6)
        return grouped, bias, score, 'attack_probability'

    # XGBoost's native exact Tree SHAP supports its categorical splits directly.
    booster = model.get_booster()
    matrix = DMatrix(features, enable_categorical=True)
    contributions = booster.predict(matrix, pred_contribs=True, approx_contribs=False)
    assert contributions.shape == (len(features), len(FEATURE_COLUMNS) + 1)
    values, bias = contributions[:, :-1].astype('float64'), contributions[:, -1].astype('float64')
    margin = booster.predict(matrix, output_margin=True).astype('float64')
    np.testing.assert_allclose(values.sum(axis=1) + bias, margin, rtol=0, atol=1e-4)
    np.testing.assert_allclose(1 / (1 + np.exp(-margin)), model.predict_proba(features)[:, 1], rtol=0, atol=1e-6)
    return values, bias, margin, 'attack_log_odds'


def run_shap_analysis(root: Path | None = None, samples_per_round: int = 200,
                      seed: int = 42, max_display: int = 12) -> dict:
    root = Path(root) if root is not None else Path(__file__).resolve().parents[1]
    base = root / 'training/artifacts'
    output = base / 'analysis/shap'
    output.mkdir(parents=True, exist_ok=True)
    manifest = json.loads((base / 'models/manifest.json').read_text(encoding='utf-8'))
    selected_entries = [e for e in manifest['models'] if (e['model'], e['candidate']) in
                        {(name, candidate) for name, candidate, _, _ in CONFIGURATIONS}]
    assert len(selected_entries) == 20
    protected = [base / 'models' / entry['model_file'] for entry in selected_entries]
    protected += [root / name for name in ['data/sessions_train.csv', 'data/splits/account_repeated_811_v3.csv',
        'utils/filter.py', 'training/evaluation_protocol.json', 'PLAN.md', 'current_state.md', 'CHECKLIST.md']]
    protected += [base / 'models/manifest.json', base / 'evaluation/val_max_f1/evaluation_predictions.csv']
    protected += sorted({base / 'models' / entry['preprocessing_file'] for entry in selected_entries})
    protected_hashes = {p: _digest(p) for p in protected}
    raw = pd.read_csv(root / 'data/sessions_train.csv', dtype='string', keep_default_na=False)
    raw.insert(0, 'row_index', np.arange(len(raw)))
    membership = pd.read_csv(root / 'data/splits/account_repeated_811_v3.csv')
    cached = pd.read_csv(base / 'evaluation/val_max_f1/evaluation_predictions.csv', float_precision='round_trip')
    accumulated = {(name, candidate): {'values': [], 'bias': [], 'data': [], 'raw_score': [],
                                      'row_index': [], 'round': [], 'label': []}
                   for name, candidate, _, _ in CONFIGURATIONS}
    importance_rows, sample_rows, checks = [], [], []

    for round_id in range(1, 6):
        roles = membership.loc[membership['round'].eq(round_id)].set_index('account_id')['role']
        test = raw.loc[raw['account_id'].map(roles).eq('test')].reset_index(drop=True)
        y = pd.to_numeric(test['label']).astype('int8')
        if len(test) > samples_per_round:
            sample_idx, _ = train_test_split(np.arange(len(test)), train_size=samples_per_round,
                                             random_state=seed + round_id - 1, stratify=y)
            sample = test.iloc[np.sort(sample_idx)].reset_index(drop=True)
        else:
            sample = test.copy()
        sample_rows.append(sample[['row_index', 'session_id', 'account_id', 'label']].assign(round=round_id))
        extractor = SessionFeatureExtractor.load(base / f'preprocessing/fold_{round_id}/preprocessing.json')
        features = extractor.transform(sample)
        assert list(features.columns) == list(FEATURE_COLUMNS) and not features.isna().any().any()
        numeric_features = features.astype({c: 'int64' for c in CATEGORICAL_COLUMNS}).to_numpy(dtype='float64')
        for name, candidate, label, _ in CONFIGURATIONS:
            entry = next(e for e in selected_entries if e['round'] == round_id
                         and e['model'] == name and e['candidate'] == candidate)
            path = base / 'models' / entry['model_file']
            if name == 'XGBoost':
                model = XGBClassifier()
                model.load_model(path)
            else:
                model = joblib.load(path)
            with threadpool_limits(limits=4):
                values, bias, raw_score, unit = _explain(model, name, features)
            expected = cached.loc[cached['round'].eq(round_id) & cached['model'].eq(name)
                                  & cached['candidate'].eq(candidate)].set_index('row_index').loc[sample['row_index'], 'score']
            np.testing.assert_allclose(model.predict_proba(features)[:, 1], expected, rtol=0, atol=1e-12)
            assert values.shape == numeric_features.shape and np.isfinite(values).all()
            checks.append({'round': round_id, 'model': name, 'candidate': candidate, 'samples': len(sample),
                           'unit': unit, 'max_additivity_error': float(np.max(np.abs(values.sum(axis=1) + bias - raw_score)))})
            mean_absolute = np.mean(np.abs(values), axis=0)
            relative = 100 * mean_absolute / mean_absolute.sum()
            for column, native, percentage in zip(FEATURE_COLUMNS, mean_absolute, relative):
                importance_rows.append({'round': round_id, 'model': name, 'candidate': candidate, 'feature': column,
                                        'mean_abs_SHAP': float(native), 'relative_importance_pct': float(percentage), 'unit': unit})
            storage = accumulated[(name, candidate)]
            for key, data in [('values', values), ('bias', bias), ('data', numeric_features),
                              ('raw_score', raw_score), ('row_index', sample['row_index'].to_numpy()),
                              ('round', np.full(len(sample), round_id)),
                              ('label', pd.to_numeric(sample['label']).to_numpy(dtype='int8'))]:
                storage[key].append(data)
            print(f'SHAP {round_id}/5 | {label} | {len(sample)} test rows | additivity verified', flush=True)

    per_round = pd.DataFrame(importance_rows)
    summary = per_round.groupby(['model', 'candidate', 'feature', 'unit'], sort=False).agg(
        relative_importance_pct=('relative_importance_pct', 'mean'),
        relative_importance_std=('relative_importance_pct', 'std'),
        mean_abs_SHAP=('mean_abs_SHAP', 'mean')).reset_index()
    summary = summary.sort_values(['model', 'candidate', 'relative_importance_pct'], ascending=[True, True, False])
    summary['rank'] = summary.groupby(['model', 'candidate']).cumcount() + 1
    per_round.to_csv(output / 'importance_per_round.csv', index=False)
    summary.to_csv(output / 'feature_importance.csv', index=False)
    pd.concat(sample_rows, ignore_index=True).to_csv(output / 'sample_membership.csv', index=False)
    pd.DataFrame(checks).to_csv(output / 'additivity_checks.csv', index=False)
    for (name, candidate), storage in accumulated.items():
        arrays = {key: np.concatenate(parts, axis=0) for key, parts in storage.items()}
        arrays['feature_names'] = np.asarray(FEATURE_COLUMNS, dtype='str')
        np.savez_compressed(output / f'{name.lower()}_{candidate}_shap.npz', **arrays)
        accumulated[(name, candidate)] = arrays

    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10})
    figure, axes = plt.subplots(2, 2, figsize=(18, 13))
    colors = ['#2563eb', '#7c3aed', '#0f766e', '#ea580c']
    for ax, (name, candidate, label, parameters), color in zip(axes.flat, CONFIGURATIONS, colors):
        top = summary.loc[summary['model'].eq(name) & summary['candidate'].eq(candidate)].head(max_display).iloc[::-1]
        ax.barh(top['feature'], top['relative_importance_pct'], xerr=top['relative_importance_std'],
                color=color, alpha=0.88, error_kw={'elinewidth': 1, 'capsize': 2, 'ecolor': '#475569'})
        ax.set_title(label + '\n' + parameters, loc='left', fontsize=12, fontweight='bold', pad=10)
        ax.set_xlabel('Mean |SHAP| tương đối (%)')
        ax.set_xlim(left=0)
        ax.spines[['top', 'right']].set_visible(False)
        ax.grid(axis='x', alpha=0.15)
        ax.set_axisbelow(True)
    figure.suptitle('Các feature mà 4 cấu hình dựa vào', fontsize=19, fontweight='bold')
    figure.tight_layout(rect=(0, 0.04, 1, 0.94), h_pad=3, w_pad=3)
    figure.text(0.02, 0.015,
        f'Chung {samples_per_round} sample test/vòng × 5 vòng. Thanh = trung bình; râu = độ lệch chuẩn giữa vòng.\n'
        'Chuẩn hóa mức quan trọng trong từng model/vòng; gộp one-hot RF về feature gốc. Không so trực tiếp SHAP thô giữa RF và XGBoost.', fontsize=10)
    bar_path = output / 'shap_feature_importance.png'
    figure.savefig(bar_path, dpi=170, bbox_inches='tight')
    figure.savefig(output / 'shap_feature_importance.svg', bbox_inches='tight')
    plt.close(figure)

    swarm, swarm_axes = plt.subplots(2, 2, figsize=(18, 14))
    for ax, (name, candidate, label, _) in zip(swarm_axes.flat, CONFIGURATIONS):
        arrays = accumulated[(name, candidate)]
        explanation = shap.Explanation(values=arrays['values'], base_values=arrays['bias'],
                                       data=arrays['data'], feature_names=list(FEATURE_COLUMNS))
        np.random.seed(seed)
        shap.plots.beeswarm(explanation, max_display=max_display, ax=ax, show=False, plot_size=None,
                            color_bar=False, alpha=0.65, s=9, group_remaining_features=False)
        ax.set_title(label, loc='left', fontsize=13, fontweight='bold', pad=12)
        ax.set_xlabel('SHAP → attack probability' if name == 'RF' else 'SHAP → attack log-odds')
    swarm.suptitle('SHAP: feature đẩy score attack lên hay xuống?', fontsize=18, fontweight='bold')
    swarm.tight_layout(rect=(0, 0.045, 1, 0.94), h_pad=3, w_pad=3)
    swarm.text(0.02, 0.015, 'Mỗi chấm là một sample test. Đỏ = giá trị feature cao; xanh = thấp. SHAP dương đẩy score attack lên.\n'
               'Mỗi điểm được giải thích so với baseline của model ở vòng tương ứng. SHAP giải thích score, không phụ thuộc ngưỡng phân loại.', fontsize=10)
    swarm_path = output / 'shap_beeswarm.png'
    swarm.savefig(swarm_path, dpi=170, bbox_inches='tight')
    swarm.savefig(output / 'shap_beeswarm.svg', bbox_inches='tight')
    plt.close(swarm)
    assert all(_digest(p) == digest for p, digest in protected_hashes.items())
    metadata = {'status': 'completed', 'models_retrained': False, 'configurations': [list(c[:3]) for c in CONFIGURATIONS],
                'fitted_models_explained': len(selected_entries), 'samples_per_round': samples_per_round,
                'sample_strategy': 'same stratified random held-out test rows for all four models in each round',
                'sample_seed': seed, 'source_features': len(FEATURE_COLUMNS),
                'RF_SHAP': 'exact TreeExplainer, tree_path_dependent, positive-class probability; sum one-hot contributions',
                'XGBoost_SHAP': 'native exact Tree SHAP pred_contribs; positive-class raw margin/log odds',
                'importance': 'mean of within-round normalized mean absolute signed-grouped SHAP; std ddof=1',
                'categorical_beeswarm_colors': 'numeric category IDs; color order is not a risk ordering',
                'thresholds_do_not_change_SHAP': True, 'account_ID_not_an_input_feature': True,
                'additivity_verified': True, 'cached_prediction_parity_verified': True,
                'model_and_accepted_files_unchanged': True,
                'versions': {name: version(name) for name in ['shap', 'numpy', 'pandas', 'scikit-learn', 'xgboost', 'matplotlib']},
                'input_sha256': {p.relative_to(root).as_posix(): digest for p, digest in protected_hashes.items()}}
    (output / 'analysis.json').write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding='utf-8')
    top_five = pd.DataFrame([{'model': label, 'top_features': ', '.join(summary.loc[
        summary['model'].eq(name) & summary['candidate'].eq(candidate)].head(5)['feature'])}
        for name, candidate, label, _ in CONFIGURATIONS])
    print(top_five.to_string(index=False), flush=True)
    return {'output': output, 'importance': summary, 'top_five': top_five,
            'bar_plot': bar_path, 'beeswarm_plot': swarm_path}


def load_shap_analysis(root: Path | None = None) -> dict:
    """Load existing SHAP results, rejecting changed model/data inputs."""
    root = Path(root) if root is not None else Path(__file__).resolve().parents[1]
    output = root / 'training/artifacts/analysis/shap'
    metadata = json.loads((output / 'analysis.json').read_text(encoding='utf-8'))
    for relative, digest in metadata['input_sha256'].items():
        if not relative.endswith('.md') and not relative.endswith('evaluation_protocol.json'):
            if _digest(root / relative) != digest:
                raise ValueError(f'SHAP input changed: {relative}. Recompute SHAP with run_shap_analysis().')
    importance = pd.read_csv(output / 'feature_importance.csv', float_precision='round_trip')
    top_five = pd.DataFrame([{'model': label, 'top_features': ', '.join(importance.loc[
        importance['model'].eq(name) & importance['candidate'].eq(candidate)].head(5)['feature'])}
        for name, candidate, label, _ in CONFIGURATIONS])
    return {'output': output, 'importance': importance, 'top_five': top_five,
            'bar_plot': output / 'shap_feature_importance.png', 'beeswarm_plot': output / 'shap_beeswarm.png'}


def verify_shap_analysis(root: Path | None = None) -> dict:
    root = Path(root) if root is not None else Path(__file__).resolve().parents[1]
    result = load_shap_analysis(root)
    output = result['output']
    base = root / 'training/artifacts'
    per_round = pd.read_csv(output / 'importance_per_round.csv', float_precision='round_trip')
    manifest = json.loads((base / 'models/manifest.json').read_text(encoding='utf-8'))
    source_samples = pd.read_csv(output / 'sample_membership.csv')
    cached = pd.read_csv(base / 'evaluation/val_max_f1/evaluation_predictions.csv', float_precision='round_trip')
    sample_indices = None
    for name, candidate, _, _ in CONFIGURATIONS:
        with np.load(output / f'{name.lower()}_{candidate}_shap.npz') as arrays:
            assert arrays['feature_names'].tolist() == list(FEATURE_COLUMNS)
            assert arrays['values'].shape == arrays['data'].shape == (len(source_samples), 67)
            keys = np.column_stack([arrays['round'], arrays['row_index']])
            if sample_indices is None:
                sample_indices = keys
            else:
                np.testing.assert_array_equal(keys, sample_indices)
            np.testing.assert_array_equal(arrays['row_index'], source_samples['row_index'])
            np.testing.assert_array_equal(arrays['round'], source_samples['round'])
            tolerance = 1e-6 if name == 'RF' else 1e-4
            np.testing.assert_allclose(arrays['values'].sum(axis=1) + arrays['bias'], arrays['raw_score'], rtol=0, atol=tolerance)
            for round_id in range(1, 6):
                mask = arrays['round'] == round_id
                expected = cached.loc[cached['round'].eq(round_id) & cached['model'].eq(name)
                                      & cached['candidate'].eq(candidate)].set_index('row_index').loc[arrays['row_index'][mask]]
                np.testing.assert_array_equal(arrays['label'][mask], expected['label'])
                probability = arrays['raw_score'][mask] if name == 'RF' else 1 / (1 + np.exp(-arrays['raw_score'][mask]))
                np.testing.assert_allclose(probability, expected['score'], rtol=0, atol=1e-6)
                absolute = np.mean(np.abs(arrays['values'][mask]), axis=0)
                relative = absolute / absolute.sum() * 100
                rows = per_round.loc[per_round['round'].eq(round_id) & per_round['model'].eq(name)
                                      & per_round['candidate'].eq(candidate)].set_index('feature').loc[list(FEATURE_COLUMNS)]
                np.testing.assert_allclose(relative, rows['relative_importance_pct'], rtol=0, atol=1e-10)
                if name == 'RF':
                    entry = next(e for e in manifest['models'] if e['round'] == round_id
                                 and e['model'] == name and e['candidate'] == candidate)
                    pipeline = joblib.load(base / 'models' / entry['model_file'])
                    encoder = pipeline.named_steps['encode']
                    mapping = [c for c, cats in zip(CATEGORICAL_COLUMNS, encoder.named_transformers_['categorical'].categories_)
                               for _ in cats]
                    mapping += [c for c in FEATURE_COLUMNS if c not in CATEGORICAL_COLUMNS]
                    actual_names = encoder.get_feature_names_out()
                    assert len(mapping) == len(actual_names)
                    assert all(actual_names[i].startswith(c + '_') if c in CATEGORICAL_COLUMNS
                               else actual_names[i] == c for i, c in enumerate(mapping))
    for _, row in result['importance'].iterrows():
        part = per_round.loc[per_round['model'].eq(row['model']) & per_round['candidate'].eq(row['candidate'])
                              & per_round['feature'].eq(row['feature'])]
        np.testing.assert_allclose(row['relative_importance_pct'], part['relative_importance_pct'].mean(), rtol=0, atol=1e-10)
        np.testing.assert_allclose(row['relative_importance_std'], part['relative_importance_pct'].std(ddof=1), rtol=0, atol=1e-10)
    report = {'status': 'passed', 'fitted_models_explained': 20, 'configurations': 4,
              'sampled_test_rows_per_configuration': len(source_samples), 'features': 67,
              'shared_test_samples_verified': True, 'positive_class_additivity_verified': True,
              'original_cached_model_predictions_matched': True, 'RF_onehot_to_source_feature_mapping_verified': True,
              'importance_normalization_and_round_std_verified': True, 'model_input_hashes_unchanged': True}
    (output / 'verification.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    return report
