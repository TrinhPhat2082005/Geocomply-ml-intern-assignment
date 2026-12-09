# Pipeline

Use the [root README](../README.md) for setup, architecture, model/default handling, file inference, HTTP endpoints, two-container Compose demo and failure semantics.

`src/` contains the runtime, including `http_server.py`; `test/` contains the virtual clock, HTTP sender, local two-process demo and regression/fault tests. `config.json` selects the trained bundle and threshold.

Feature-extractor tests live separately in [`training/tests/`](../training/tests/). `make test` runs both groups.
