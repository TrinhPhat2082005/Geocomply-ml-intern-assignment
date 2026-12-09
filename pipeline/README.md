# Pipeline

Use the [root README](../README.md#how-to-run) for step-by-step setup, execution and where to find results. The [evaluation guide](test/README.md) explains the virtual clock, HTTP replay, scheduling, protocol, metrics and failure semantics.

`src/` contains the runtime, including `http_server.py`; `test/` contains the virtual clock, HTTP sender, local two-process demo and regression/fault tests. `config.json` selects the trained bundle and threshold.

Feature-extractor tests live separately in [`training/tests/`](../training/tests/). `make test` runs both groups.
