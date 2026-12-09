"""Fast regression/fault suite with a machine-readable result and console details."""

import argparse
import time
import unittest
from pathlib import Path

from pipeline.src.metrics import write_summary


class CaseResults(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.cases = []

    def addSuccess(self, test):
        super().addSuccess(test)
        self.cases.append({'test':test.id(), 'status':'passed'})

    def addFailure(self, test, error):
        super().addFailure(test, error)
        self.cases.append({'test':test.id(), 'status':'failed'})

    def addError(self, test, error):
        super().addError(test, error)
        self.cases.append({'test':test.id(), 'status':'error'})

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.cases.append({'test':test.id(), 'status':'skipped', 'reason':reason})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-root', type=Path, default=Path('evaluation'))
    args = parser.parse_args(argv)
    started = time.perf_counter()
    loader = unittest.TestLoader()
    suite = unittest.TestSuite([loader.discover('pipeline/test', pattern='test_*.py'),
                               unittest.TestLoader().discover('training/tests', pattern='test_filter.py')])
    result = unittest.TextTestRunner(verbosity=2, resultclass=CaseResults).run(suite)
    summary = {'passed': result.wasSuccessful(), 'tests': result.testsRun,
               'elapsed_seconds': time.perf_counter() - started, 'test_cases': result.cases,
               'failures': [{'test':str(case), 'traceback':detail} for case, detail in result.failures],
               'errors': [{'test':str(case), 'traceback':detail} for case, detail in result.errors],
               'skipped': [{'test':str(case), 'reason':reason} for case, reason in result.skipped]}
    write_summary(args.output_root/'test_report.json', summary)
    from pipeline.test.evaluate import build_index
    build_index(args.output_root)
    return 0 if result.wasSuccessful() else 1


if __name__ == '__main__':
    raise SystemExit(main())
