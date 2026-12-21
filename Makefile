BUF ?= buf
DEMO_MANIFEST ?= examples/demo.yaml
BASE_BRANCH ?= main
GENERATED_DIRS := api/gen/go internal/repl/gen/go

.PHONY: ci format lint generate check-generated breaking vet test demo demo-large demo-final demo-final-seed

demo-large: DEMO_MANIFEST = examples/demo-large.yaml
demo-large: demo

demo:
	go build -o .demo-bin/ ./cmd/emulator ./cmd/repl ./cmd/kv-engine
	./.demo-bin/emulator --manifest "$(DEMO_MANIFEST)"

demo-final:
	go build -o .demo-bin/ ./cmd/emulator ./cmd/repl ./cmd/kv-engine ./cmd/grpc-proxy ./cmd/clusterstat ./cmd/kvctl
	./.demo-bin/emulator --final --direct-peers --proxy-address 127.0.0.1:9000 --final-data-dir .demo-data/final-compression --manifest examples/final/base.yaml

demo-final-seed:
	./.demo-bin/emulator --seed-final --proxy-address 127.0.0.1:9000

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
