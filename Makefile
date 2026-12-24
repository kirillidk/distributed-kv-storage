BUF ?= buf
ISOLATED_MANIFEST := cmd/emulator/testdata/isolated.yaml
DEMO_MANIFEST ?= $(ISOLATED_MANIFEST)
# Keep the network isolation demo's WALs separate from the presentation.
DEMO_WORKDIR = $(if $(filter $(CURDIR)/$(ISOLATED_MANIFEST) $(CURDIR)/examples/%,$(abspath $(DEMO_MANIFEST))),.demo-data/isolated,.)
BASE_BRANCH ?= main
GENERATED_DIRS := api/gen/go internal/repl/gen/go

.PHONY: ci format lint generate check-generated breaking vet test demo demo-large demo-final demo-final-seed

demo-large: DEMO_MANIFEST = cmd/emulator/testdata/large.yaml
demo-large: demo

demo:
	go build -o .demo-bin/ ./cmd/emulator ./cmd/repl ./cmd/kv-engine
	mkdir -p "$(DEMO_WORKDIR)"
	cd "$(DEMO_WORKDIR)" && "$(CURDIR)/.demo-bin/emulator" --manifest "$(abspath $(DEMO_MANIFEST))"

demo-final:
	go run ./cmd/kvctl up -f examples/base.yaml
	go run ./cmd/kvctl demo final-7

demo-final-seed:
	go run ./cmd/emulator --seed-final --manifest examples/base.yaml --proxy-address 127.0.0.1:9000

ci: lint check-generated vet test

format:
	$(BUF) format -w

lint:
	$(BUF) format --diff --exit-code
	$(BUF) lint

generate:
	$(BUF) generate
	$(BUF) generate --template internal/repl/buf.gen.yaml

check-generated: generate
	git diff --exit-code -- $(GENERATED_DIRS)
	test -z "$$(git ls-files --others --exclude-standard $(GENERATED_DIRS))"

breaking:
	$(BUF) breaking --against '.git#branch=$(BASE_BRANCH)'

vet:
	go vet ./...

test:
	go test ./...
