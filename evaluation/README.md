# Pipeline evaluation

The [root README](../README.md#how-to-run) gives exact run steps and output locations. The [evaluation guide](../pipeline/test/README.md) explains the virtual clock and HTTP replay, output schema, latency definitions and limits.

Generated output is local: `output_clock_ao/` for the full-file virtual schedule; `output_replay/` for the HTTP demo. Each contains scores/errors, timings, checkpoint, summary, audit and REPORT.md. HTTP also writes selection, segment, sender timings and client/server summaries. `RESULTS.md` and `test_report.json` summarize results. Runtime output is not committed.
