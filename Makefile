.POSIX:

# Trailing `## text` would become part of the value (make keeps the spaces and
# the comment), so variable docs live in DOC_VARS below instead.
CONTAINER ?= podman
COMPOSE ?= docker compose
COMPOSE_FILE ?= docker-compose.yaml
IMAGE ?= lighthouse:latest
GIT_SHA ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null)
MEMORY ?= 8g
CPUS ?= 6
CARGO ?= cargo
ARGS ?=

define DOC_VARS
CONTAINER    container engine used to build the image (default: podman)
COMPOSE      compose command (default: docker compose)
COMPOSE_FILE compose file for up/down/logs (default: docker-compose.yaml)
IMAGE        image tag to build (default: lighthouse:latest)
GIT_SHA      commit stamped into the image (default: current HEAD)
MEMORY       memory cap for the image build, podman only (default: 8g)
CPUS         CPU cap for the image build, podman only (default: 6)
CARGO        cargo binary to invoke (default: cargo)
ARGS         extra flags forwarded to cargo
endef
export DOC_VARS

# Every compose service in this repo shares one image, but each declares its own
# `build:`, so `compose build` starts them all at once and every copy compiles
# DuckDB with all cores. Building the image once, in a capped cgroup, is what
# keeps a build from exhausting RAM and taking the desktop with it. Only podman
# supports CPU limits on build (as a CFS quota, since `build` has no --cpus);
# other engines build uncapped.
CPU_QUOTA := $(shell echo $$(( $(CPUS) * 100000 )))

ifeq ($(notdir $(CONTAINER)),podman)
LIMIT_FLAGS := --memory $(MEMORY) --memory-swap $(MEMORY) --cpu-period 100000 --cpu-quota $(CPU_QUOTA)
else
LIMIT_FLAGS :=
endif

# Recipes for this Makefile

.PHONY: default
default: help

.PHONY: all
all: build ## Build the container image

.PHONY: build
build: ## Build the container image once, with memory and CPU caps
	@$(CONTAINER) build $(LIMIT_FLAGS) \
		--build-arg GIT_SHA=$(GIT_SHA) -t $(IMAGE) .

.PHONY: up
up: ## Start COMPOSE_FILE using the already built image
	@$(COMPOSE) -f $(COMPOSE_FILE) up -d --no-build

.PHONY: down
down: ## Stop COMPOSE_FILE
	@$(COMPOSE) -f $(COMPOSE_FILE) down

.PHONY: logs
logs: ## Follow logs for COMPOSE_FILE
	@$(COMPOSE) -f $(COMPOSE_FILE) logs -f

.PHONY: rebuild
rebuild: build ## Build the image, then restart COMPOSE_FILE on it
	@$(COMPOSE) -f $(COMPOSE_FILE) up -d --no-build --force-recreate

.PHONY: cargo-build
cargo-build: ## Build the binary natively with cargo
	@$(CARGO) build --locked --release $(ARGS)

.PHONY: test
test: ## Run Rust tests
	@scripts/ci-test.sh --locked $(ARGS)

.PHONY: lint
lint: ## Run clippy with warnings denied
	@$(CARGO) clippy --locked --all-targets -- -D warnings

.PHONY: fmt
fmt: ## Format Rust sources
	@$(CARGO) fmt --all

.PHONY: fmt-check
fmt-check: ## Check Rust formatting
	@$(CARGO) fmt --all -- --check

.PHONY: clean
clean: ## Remove cargo build artifacts
	@$(CARGO) clean

.PHONY: help
help: ## Show this help
	@echo
	@printf '\033[34mtargets:\033[0m\n'
	@grep -hE '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) |\
		sort |\
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'
	@echo
	@printf '\033[34moptional variables:\033[0m\n'
	@printf '%s\n' "$$DOC_VARS" |\
		awk '{name = $$1; $$1 = ""; sub(/^ /, ""); printf "  \033[36m%-15s\033[0m %s\n", name, $$0}'
	@echo
	@printf '\033[34mrecipes:\033[0m\n'
	@grep -hE '^##.*$$' $(MAKEFILE_LIST) |\
		awk 'BEGIN {FS = "## "}; /^## [a-zA-Z_-]/ {printf "  \033[36m%s\033[0m\n", $$2}; /^##  / {printf "  %s\n", $$2}'

## make build
##  MEMORY=12g CPUS=8 make build   raise the build caps
## make up
##  COMPOSE_FILE=docker-compose.global.yaml make up   start the global tier
## make rebuild
##  COMPOSE_FILE=docker-compose.cluster.yaml make rebuild   build, then restart
