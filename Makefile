BINARY   := shunt
IMAGE    ?= shunt:dev
PLATFORM ?= linux/amd64
GOTOOLCHAIN := go1.26.12

.PHONY: build test vet fmt lint docker helm-lint helm-package kustomize run tidy clean

build: ## Build the static binary
	CGO_ENABLED=0 GOTOOLCHAIN=$(GOTOOLCHAIN) go build -trimpath -ldflags="-X main.version=$${VERSION:-dev}" -o $(BINARY) ./cmd/shunt

.PHONY: check-revision
check-revision: ## Validate a fork release tag against the upstream baseline
	@set -eu; \
	version=$$(cat REVISION); \
	printf '%s\n' "$$version" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+-r[1-9][0-9]*$$'; \
	base=$${version%-r*}; \
	entry=$$(git grep -h -m1 -E '^## \[[0-9]+\.[0-9]+\.[0-9]+\]' -- CHANGELOG.md); \
	case "$$entry" in "## [$$base]"*) ;; *) echo "Revision does not match changelog"; exit 1 ;; esac; \
	test "$$TAG" = "v$$version"

test: ## Run unit tests
	GOTOOLCHAIN=$(GOTOOLCHAIN) go test ./...

vet: ## go vet
	GOTOOLCHAIN=$(GOTOOLCHAIN) go vet ./...

fmt: ## Format the tree
	gofmt -l -w .

lint: ## gofmt + vet check (CI gate)
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed:"; gofmt -l .; exit 1; }
	GOTOOLCHAIN=$(GOTOOLCHAIN) go vet ./...

docker: ## Build the container image (set PLATFORM=linux/arm64 to cross-build)
	podman build --platform $(PLATFORM) -t $(IMAGE) .

helm-lint: ## Lint the Helm chart
	helm lint charts/shunt

helm-package: ## Package the chart for IMAGE_NAME and VERSION
	@test -n "$(IMAGE_NAME)" && test -n "$(VERSION)"
	mkdir -p dist
	chart=$$(mktemp -d)/shunt; \
	cp -R charts/shunt "$$chart" && \
	sed -i 's|^  repository: .*|  repository: $(IMAGE_NAME)|' "$$chart/values.yaml" && \
	helm package "$$chart" --version "$(VERSION)" --app-version "$(VERSION)" --destination dist
	helm template shunt "dist/shunt-$(VERSION).tgz" | grep -F 'image: "$(IMAGE_NAME):$(VERSION)"'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set holds.enabled=true,persistence.enabled=true,config.maxActiveTests=4,config.retryBudget=2 | grep -A1 'name: SHUNT_RUN_NOW_FAILURE' | grep -F 'value: "hold"'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set holds.enabled=true,postgres.existingSecret=db,replicaCount=2,holds.runNowFailure=bisect | grep -A1 'name: SHUNT_RUN_NOW_FAILURE' | grep -F 'value: "bisect"'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.traceAttempts=null,config.traceTitles=null,explainSecret=null | grep -A1 'name: SHUNT_TRACE_ATTEMPTS' | grep -F 'value: "0"'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.traceAttempts=32,config.traceTitles=compact,explainSecret.existingSecret=reader | grep -F 'name: SHUNT_EXPLAIN_TOKEN'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.traceAttempts=1 2>&1 | grep -F 'requires explainSecret.existingSecret'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.traceAttempts=257 2>&1 | grep -F 'must be between 0 and 256'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.traceTitles=compact 2>&1 | grep -F 'compact titles require history'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set holds.runNowFailure=bisect 2>&1 | grep -F 'operator settings require holds.enabled=true'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set holds.enabled=true,persistence.enabled=true,holds.runNowFailure=invalid 2>&1 | grep -F 'holds.runNowFailure must be hold or bisect'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.maxActiveTests=4 2>&1 | grep -F 'config.maxActiveTests requires holds.enabled=true'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.retryBudget=2 2>&1 | grep -F 'config.retryBudget requires a positive config.maxActiveTests'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.maxActiveTests=-1 2>&1 | grep -F 'config.maxActiveTests and config.retryBudget must be nonnegative integers'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.retryBudget=invalid 2>&1 | grep -F 'config.maxActiveTests and config.retryBudget must be nonnegative integers'

kustomize: ## Render the Kustomize base
	kubectl kustomize deploy/kustomize/base >/dev/null

run: build ## Build + run (expects SHUNT_* env)
	./$(BINARY)

tidy: ## go mod tidy
	GOTOOLCHAIN=$(GOTOOLCHAIN) go mod tidy

clean:
	rm -f $(BINARY)
