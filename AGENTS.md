# AGENTS.md

## Cursor Cloud specific instructions

### Overview

VecLite is a Go library (not a standalone service). There are no external services, databases, or Docker containers required. All commands are in the `Makefile`; see `README.md` for details.

### Quick reference

| Task | Command |
|------|---------|
| Install deps | `make deps` |
| Build | `make build` |
| Test | `make test` |
| Lint | `make lint` |
| Run example | `make example` |
| Format | `make fmt` |

### Non-obvious notes

- `golangci-lint` must be installed separately (`go install` or the official install script) and available on `PATH`. The VM update script handles this, but if lint fails with "command not found", ensure `$(go env GOPATH)/bin` is on `PATH` (already added to `~/.bashrc`).
- Lint reports pre-existing `errcheck` and `unused` warnings in test files; these are not regressions.
- `make example` creates `veclite_example.db` and `veclite_example.db.graph` in the working directory. Clean them up with `rm -f veclite_example.db*` or `make clean`.
