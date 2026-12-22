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

kustomize: ## Render the Kustomize base
	kubectl kustomize deploy/kustomize/base >/dev/null

run: build ## Build + run (expects SHUNT_* env)
	./$(BINARY)

tidy: ## go mod tidy
	GOTOOLCHAIN=$(GOTOOLCHAIN) go mod tidy

clean:
	rm -f $(BINARY)
