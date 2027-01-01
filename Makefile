SHELL := /bin/bash
CARGO ?= cargo
BUF ?= buf

.PHONY: proto-deps test-k8s clean proto-descriptor build test test-examples hygiene hygiene-selftest check-observability lint-proto proto-openapi mutants

# Removes every build output: the workspace target, the spikes' targets, and any stray target
# directory under examples/ or internal/. Sources and generated protos are kept.
clean:
	$(CARGO) clean
	find . -type d \( -name target -o -name 'target-*' \) -prune -not -path './target' -exec rm -rf {} +
	rm -f deploy/docker/tributary
	@if command -v docker >/dev/null 2>&1; then docker volume rm -f tributary-linux-target tributary-cargo-registry >/dev/null; fi

# Needs docker, kind and kubectl; not part of test-examples.
test-k8s:
	deploy/k8s/test.sh

build:
	$(CARGO) build --workspace

test: hygiene-selftest hygiene check-observability
	$(CARGO) nextest run --workspace
	$(CARGO) test --workspace --doc

test-examples:
	@QUIET=1 examples/test_all.sh

# Mutation testing of the pure rules (rollout decisions, usage windows, retry); not part of the
# default gates because it rebuilds and reruns the kernel tests once per mutant. A surviving
# mutant is a guard no test pins: add the test, do not exclude the mutant. Needs cargo-mutants.
MUTANT_FILES := rollout.rs usage.rs retry.rs
mutants:
	$(CARGO) mutants -p tributary-kernel --output target/mutants $(foreach f,$(MUTANT_FILES),--file crates/kernel/src/$(f))

hygiene-selftest:
	scripts/tests/hygiene-selftest.sh
	scripts/tests/complexity-selftest.sh
	scripts/tests/examples-selftest.sh

hygiene:
	scripts/hygiene-check.sh .
	scripts/complexity-check.sh .

check-observability:
	scripts/check-observability.sh .

lint-proto:
	$(BUF) format -d --exit-code proto && $(BUF) lint

# The PlexSpaces method-access declaration our protos import, fetched from the pinned release tag
# and verified against a recorded SHA-256; the file is checked in, so builds need no network.
PLEXSPACES_TAG := v0.3.1
ACCESS_PROTO_SHA256 := 44c95194970a1f469370d50bd429c86c533302e7885bef4f355eb543f0e41819
ACCESS_PROTO := third_party/proto/plexspaces/v1/security/access.proto
proto-deps:
	@d="$$(mktemp -d)" && trap 'rm -rf "$$d"' EXIT && \
	curl -fsSL "https://raw.githubusercontent.com/bhatti/PlexSpaces/$(PLEXSPACES_TAG)/proto/plexspaces/v1/security/access.proto" -o "$$d/access.proto" && \
	echo "$(ACCESS_PROTO_SHA256)  $$d/access.proto" | shasum -a 256 -c - && cp "$$d/access.proto" $(ACCESS_PROTO)

# Swagger/OpenAPI documents, one per proto file, under docs/tributary.
proto-openapi:
	$(BUF) generate proto --template buf.gen.docs.yaml

# The standard long-running operations types the Admin API serves (from the googleapis dependency);
# run after `buf generate` when buf.gen.yaml changes.
proto-google:
	$(BUF) generate buf.build/googleapis/googleapis --template buf.gen.google.yaml --path google/longrunning/operations.proto --path google/rpc/status.proto

# Descriptor set (with imports, so buf.validate rules resolve) used for YAML parsing and validation.
proto-descriptor:
	$(BUF) build -o crates/proto/src/generated/descriptor.binpb
