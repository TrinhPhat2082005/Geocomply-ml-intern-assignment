"""Check portable packaging in an isolated export; reuse the installed interpreter."""

import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

from pipeline.src.metrics import write_summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-root', type=Path, default=Path('evaluation/reproducibility'))
    args = parser.parse_args(argv)
    root = Path.cwd().resolve()
    folder = args.output_root.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    export = Path(tempfile.mkdtemp(prefix='clean_export_', dir=folder)).resolve()
    ignored = shutil.ignore_patterns('__pycache__', '*.pyc', '.ipynb_checkpoints')
    for name in ('pipeline/src','pipeline/test','utils','training/checkpoint_4_pipeline'):
        shutil.copytree(root/name, export/name, ignore=ignored)
    files = ('pipeline/config.json','pipeline/Dockerfile','pipeline/README.md','requirements.txt',
             'Makefile','docker.yml','.dockerignore','README.md','training/tests/test_filter.py',
             'data/stream_sessions.csv','data/sessions_train.csv','evaluation/README.md')
    for name in files:
        target = export/name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root/name, target)
    # Only dependency locations outside the source tree may be inherited. This
    # deliberately excludes original project code, notebooks and CV artifacts.
    dependency_paths = []
    for entry in sys.path:
        if entry and Path(entry).resolve() == root/'.training_runtime':
            dependency_paths.append(str(Path(entry).resolve()))
    environment = os.environ.copy()
    environment.pop('PIPELINE_CONFIG', None)
    environment.pop('PIPELINE_OUTPUT_DIR', None)
    environment['PYTHONPATH'] = os.pathsep.join(dependency_paths)
    commands = ([sys.executable,'-m','pipeline.test.run_tests'],
                [sys.executable,'-m','pipeline.test.demo','--count','20','--gap-cap-seconds','0.02'])
    steps = []
    for index, command in enumerate(commands, start=1):
        started = time.perf_counter()
        completed = subprocess.run(command, cwd=export, env=environment, capture_output=True,
                                   text=True, encoding='utf-8', errors='replace', timeout=180)
        (folder/f'step_{index}.log').write_text(completed.stdout + completed.stderr, encoding='utf-8')
        steps.append({'command':command[1:], 'exit_code':completed.returncode,
                      'elapsed_seconds':time.perf_counter()-started})
        if completed.returncode:
            break
    copied_files = [path for path in export.rglob('*') if path.is_file()
                    and '__pycache__' not in path.parts and not path.name.endswith('.pyc')
                    and 'output' not in path.parts and not path.is_relative_to(export/'evaluation')]
    hashes = {path.relative_to(export).as_posix():hashlib.sha256(path.read_bytes()).hexdigest()
              for path in copied_files}
    summary = {'passed': all(step['exit_code'] == 0 for step in steps) and len(steps)==len(commands),
               'kind':'isolated source export, existing interpreter/dependencies',
               'not_verified_by_this_command':'dependency installation (reuses this interpreter) or Docker',
               'export_directory':str(export), 'steps':steps, 'file_sha256':hashes,
               'original_project_on_pythonpath':False}
    write_summary(folder/'local_export.json', summary)
    print(f"Isolated export {'PASS' if summary['passed'] else 'FAIL'}: {export}")
    return 0 if summary['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
