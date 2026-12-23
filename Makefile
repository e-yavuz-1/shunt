BINARY   := shunt
IMAGE    ?= shunt:dev
PLATFORM ?= linux/amd64
GOTOOLCHAIN := go1.25.12

.PHONY: build test vet fmt lint docker helm-lint helm-package kustomize run tidy clean

build: ## Build the static binary
	CGO_ENABLED=0 GOTOOLCHAIN=$(GOTOOLCHAIN) go build -trimpath -o $(BINARY) ./cmd/shunt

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
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.maxActiveTests=4 2>&1 | grep -F 'config.maxActiveTests requires holds.enabled=true'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.retryBudget=2 2>&1 | grep -F 'config.retryBudget requires a positive config.maxActiveTests'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.maxActiveTests=-1 2>&1 | grep -F 'config.maxActiveTests and config.retryBudget must be nonnegative integers'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set config.retryBudget=invalid 2>&1 | grep -F 'config.maxActiveTests and config.retryBudget must be nonnegative integers'
	helm template shunt "dist/shunt-$(VERSION).tgz" --set holds.enabled=true,persistence.enabled=true,config.maxActiveTests=4,config.retryBudget=2 >/dev/null
	helm template shunt "dist/shunt-$(VERSION).tgz" --set holds.enabled=true,postgres.existingSecret=db,replicaCount=2,config.maxActiveTests=4 >/dev/null

kustomize: ## Render the Kustomize base
	kubectl kustomize deploy/kustomize/base >/dev/null

run: build ## Build + run (expects SHUNT_* env)
	./$(BINARY)

tidy: ## go mod tidy
	GOTOOLCHAIN=$(GOTOOLCHAIN) go mod tidy

clean:
	rm -f $(BINARY)
