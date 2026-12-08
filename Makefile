PYTHON ?= python3
PYTHONPATH := src

.PHONY: test demo bench fuzz serve clean

test:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m silo_transfer_fsm.cli demo

bench:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m silo_transfer_fsm.cli bench --items 600

fuzz:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m silo_transfer_fsm.cli fuzz --seed 42 --iterations 40

serve:
	PYTHONPATH=$(PYTHONPATH) $(PYTHON) -m silo_transfer_fsm.cli serve --host 0.0.0.0 --port 8000

clean:
	find . -type d -name "__pycache__" -prune -exec rm -rf {} +
