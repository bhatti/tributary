SHELL := /bin/bash
CARGO ?= cargo
BUF ?= buf

.PHONY: proto-deps test-k8s clean proto-descriptor build test test-examples hygiene hygiene-selftest check-observability lint-proto proto-openapi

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
	@for t in examples/*/test.sh; do bash $$t || exit 1; done

hygiene-selftest:
	scripts/tests/hygiene-selftest.sh

hygiene:
	scripts/hygiene-check.sh .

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
