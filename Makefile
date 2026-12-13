.PHONY: test vet bench experiments plots all

test:
	go test ./...

vet:
	go vet ./...

bench:
	go test -run XXX -bench . -benchmem ./sim

experiments:
	go run ./cmd/experiments -out results

plots:
	test -d .venv || (uv venv .venv && uv pip install --python .venv/bin/python matplotlib)
	.venv/bin/python scripts/plot.py

all: vet test experiments plots
