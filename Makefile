PYTHON ?= python
OUTPUT_ROOT ?= evaluation
QUEUE_SIZE ?= 1024
REPLAY_COUNT ?= 100
GAP_CAP_SECONDS ?= 0.1
export QUEUE_SIZE REPLAY_COUNT GAP_CAP_SECONDS

.PHONY: install run clock evaluate test reproduce serve resume replay docker-build docker-test docker-clock docker-run docker-down

install:
	$(PYTHON) -m pip install -r requirements.txt

run: clock

clock:
	$(PYTHON) -m pipeline.test.evaluate --mode clock --output-root "$(OUTPUT_ROOT)" --queue-size $(QUEUE_SIZE)

test:
	$(PYTHON) -m pipeline.test.run_tests --output-root "$(OUTPUT_ROOT)"

evaluate:
	$(MAKE) test
	$(MAKE) clock
	$(MAKE) replay

reproduce:
	$(PYTHON) -m pipeline.test.reproduce --output-root "$(OUTPUT_ROOT)/reproducibility"

serve:
	$(PYTHON) -m pipeline.src --queue-size $(QUEUE_SIZE)

resume:
	$(PYTHON) -m pipeline.src --queue-size $(QUEUE_SIZE) --resume

replay:
	$(PYTHON) -m pipeline.test.demo --output-root "$(OUTPUT_ROOT)" --count $(REPLAY_COUNT) --gap-cap-seconds $(GAP_CAP_SECONDS) --queue-size $(QUEUE_SIZE)

docker-build:
	docker compose -f docker.yml build inference

docker-test:
	docker compose -f docker.yml run --rm tests

docker-clock:
	docker compose -f docker.yml run --rm clock

docker-run:
	docker compose -f docker.yml up --abort-on-container-exit --exit-code-from replay --force-recreate inference replay

docker-down:
	docker compose -f docker.yml down --remove-orphans
