# make check / test / build / vet / fmt / shell / run, from the host or inside
# the dev container. The host has no Go by design (Decisions), so there each
# target runs itself again in the dev container (docker compose, the active
# Docker context, no engine named). Inside it, and in CI, Go is on the PATH and
# the rules below run.
#
#   make test                          all tests, every module, with -race
#   make test RUN=TestSaga             only tests matching the -run regexp
#   make test RUN=TestSaga PKG=./tarotest/...
#   make build                         go build, native and js/wasm
#   make shell                         a shell in the dev container
#   make run CMD="go env GOVERSION"    any one command in the dev container

# Packages to test/build/vet inside each module, and the go test -run filter.
PKG ?= ./...
RUN ?=

TARGETS := check test build vet fmt

ifeq ($(shell command -v go),)

# Run as the host user so files written in the mounted repo aren't root's.
DEV := HOST_UID=$$(id -u) HOST_GID=$$(id -g) docker compose run --rm --no-deps dev

.PHONY: $(TARGETS) shell run

$(TARGETS):
	@$(DEV) make $@ PKG='$(PKG)' RUN='$(RUN)'

shell:
	@$(DEV) bash

run:
	@$(DEV) $(CMD)

else

# Every directory that has a go.mod is a module; nested modules added later are
# picked up without editing this file.
MODULES := $(patsubst %/go.mod,%,$(shell find . -name go.mod -not -path './spec/*' -not -path './.git/*' | sort))

RUNFLAG := $(if $(RUN),-run '$(RUN)')

.PHONY: $(TARGETS) shell run

check:
	@set -e; for m in $(MODULES); do \
		echo "== $$m"; \
		( cd $$m; \
		  out=$$(gofmt -l .); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi; \
		  go vet ./...; \
		  staticcheck ./...; \
		  go test -race ./...; \
		  GOOS=js GOARCH=wasm go build ./... ); \
	done

test:
	@set -e; for m in $(MODULES); do ( cd $$m; go test -race $(RUNFLAG) $(PKG) ); done

build:
	@set -e; for m in $(MODULES); do ( cd $$m; go build $(PKG); GOOS=js GOARCH=wasm go build $(PKG) ); done

vet:
	@set -e; for m in $(MODULES); do ( cd $$m; go vet $(PKG); staticcheck $(PKG) ); done

fmt:
	@set -e; for m in $(MODULES); do ( cd $$m; gofmt -w . ); done

shell:
	@echo "already inside the dev container"

run:
	@$(CMD)

endif
