# make check / make test / make fmt, from the host or inside the dev container.
# The host has no Go by design (Decisions), so there each target runs itself
# again in the dev container through ./dev. Inside it, and in CI, Go is on the
# PATH and the rules below run.
ifeq ($(shell command -v go),)

.PHONY: check test fmt

check test fmt:
	@./dev make $@

else

# Every directory that has a go.mod is a module; nested modules added later are
# picked up without editing this file.
MODULES := $(patsubst %/go.mod,%,$(shell find . -name go.mod -not -path './spec/*' -not -path './.git/*' | sort))

.PHONY: check test fmt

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
	@set -e; for m in $(MODULES); do ( cd $$m; go test -race ./... ); done

fmt:
	@set -e; for m in $(MODULES); do ( cd $$m; gofmt -w . ); done

endif
