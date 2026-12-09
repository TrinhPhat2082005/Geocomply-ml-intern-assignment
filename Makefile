PYTHON ?= python
OUTPUT_ROOT ?= evaluation
QUEUE_SIZE ?= 1024

.PHONY: install run clock evaluate test reproduce serve resume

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

reproduce:
	$(PYTHON) -m pipeline.test.reproduce --output-root "$(OUTPUT_ROOT)/reproducibility"

serve:
	$(PYTHON) -m pipeline.src --queue-size $(QUEUE_SIZE)

resume:
	$(PYTHON) -m pipeline.src --queue-size $(QUEUE_SIZE) --resume
