GO ?= go
COVER_MIN ?= 95
MODULES := . envelope nats outbox smtp
export GOWORK := off

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test cover programs check vuln integration integration-nats integration-outbox

help: ## List targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-12s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

define in_modules
	@set -e; for module in $(MODULES); do (cd "$$module" && $(1)); done
endef

fmt: ## Format Go files
	gofmt -w .

fmt-check: ## Check formatting
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

TIDY = GOWORK=off $(GO) mod tidy -diff

tidy: ## Verify module metadata against the selected dependencies
	$(call in_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

cover: ## Verify coverage with randomized race tests in each module
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(MODULES); do (cd "$$module" && \
		pkg=. && if [ "$$module" = "." ]; then pkg=./...; fi && \
		$(GO) test -race -shuffle=on -count=1 -coverpkg="$$pkg" -coverprofile="$$tmp/cover" ./... && \
		$(GO) tool cover -func="$$tmp/cover" > "$$tmp/report" && \
		awk -v min="$(COVER_MIN)" '/^total:/ { print; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report"); done

vuln: ## Scan for reachable vulnerabilities
	$(call in_modules,govulncheck ./...)

programs: ## Run the standalone example programs
	$(GO) run ./examples/orders

check: fmt-check tidy vet fix cover programs ## Run the repository checks

integration: integration-nats integration-outbox ## Test disposable transport and database containers

integration-nats: ## Test against NATS JetStream
	./scripts/integration.sh nats

integration-outbox: ## Test the SQL relay on PostgreSQL and MySQL
	./outbox/scripts/integration.sh
