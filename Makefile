GO ?= go
COVER_MIN ?= 95
MODULES := . nats outbox smtp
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
	@test -z "$$(gofmt -l .)"

ifeq ($(GOWORK),off)
TIDY = $(GO) mod tidy -diff
else
TIDY = python3 "$(CURDIR)/scripts/check-tidy.py" "$(GO)"
endif

tidy: ## Verify module metadata against the selected dependencies
	$(call in_modules,$(TIDY))

vet: ## Run static analysis in every module
	$(call in_modules,$(GO) vet ./...)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@status=0; for mod in $$(find . -name go.mod -not -path './.git/*' | sort); do \
		dir=$$(dirname "$$mod"); out=$$(cd "$$dir" && $(GO) fix -diff ./...); \
		if [ -n "$$out" ]; then printf '%s\n' "$$out"; status=1; fi; \
	done; exit $$status

test: ## Run tests
	$(call in_modules,$(GO) test -count=1 ./...)

cover: ## Verify coverage with randomized race tests in each module
	@set -eu; tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(MODULES); do (cd "$$module" && \
		pkg=. && if [ "$$module" = "." ]; then pkg=./...; fi && \
		$(GO) test -race -shuffle=on -count=1 -coverpkg="$$pkg" -coverprofile="$$tmp/cover" ./... && \
		$(GO) tool cover -func="$$tmp/cover" | awk -v min="$(COVER_MIN)" '/^total:/ { print; exit ($$NF+0 < min) }'); done

vuln: ## Scan for reachable vulnerabilities
	$(call in_modules,govulncheck ./...)

programs: ## Run the standalone example programs
	$(GO) run ./examples/orders

check: fmt-check tidy vet fix cover programs ## Run the repository checks

integration: integration-nats integration-outbox ## Test disposable transport and database containers

integration-nats: ## Test against NATS JetStream
	./integration.sh nats

integration-outbox: ## Test the SQL relay on PostgreSQL and MySQL
	./outbox/integration.sh
