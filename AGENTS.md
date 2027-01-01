# AGENTS.md - Developer Guide for AI Coding Assistants

This guide is for AI coding assistants working on the ha-mqtt library.

## Project Overview

Shared Go library (`github.com/markis/ha-mqtt`) for MQTT bridges with Home
Assistant integration. It holds the code [csible2mqtt](https://github.com/markis/csible2mqtt)
and [rtlsdr2mqtt](https://github.com/markis/rtlsdr2mqtt) used to duplicate:
MQTT transport, discovery payloads, the availability contract, MQTT config
loading and the decoder supervision loop.

Device-specific logic (entity tables, protocol decoders, hardware access)
belongs in the applications, not here.

## Packages

- `mqtt` - Paho client with request timeouts, TLS and last will. No Home
  Assistant knowledge; `HADiscoveryPayload`, `StatePayload`, `DeviceInfo`,
  `OriginInfo` and `Component` live in `discovery`.
- `discovery` - Discovery/state payload types, topic and unique-ID helpers,
  `NormalizeID`, `ValueTemplate`, and the `Builder`.
- `config` - `MQTTConfig`, `TLSConfig`, `HomeAssistantConfig` (struct-tag
  defaults), `Locate`/`Load`, Supervisor MQTT lookup, verbosity validation,
  `DeviceRetryInterval`.
- `bridge` - Availability contract and publishing workflow. Owns the retained
  last will, `online` re-assertion on connect, discovery refresh on Home
  Assistant's birth message, and retained state/attributes/discovery
  publishes.
- `runner` - Generic (`Source[M]`) decoder supervision: start, restart, sleep
  mode, health-check heartbeat, graceful shutdown.
- `healthcheck` - Heartbeat file (`*File`, nil-safe).

## Build, Test, and Lint Commands

```bash
make build                    # go build ./...
make test                     # go test -v ./...
make test-coverage            # coverage.out + coverage.html
make lint                     # golangci-lint run (pinned by .config/mise.toml)
make lint-fix                 # golangci-lint run --fix
make fmt                      # golangci-lint fmt (gofumpt + goimports)
make check-all                # fmt + lint + test
go test -run TestBuilder ./discovery  # single test
```

Tool versions are pinned in `.config/mise.toml`; `make install-tools` (or `mise
install`) matches CI, which uses `jdx/mise-action`.

## Code Style and Conventions

- Standard library imports, then third-party, then `github.com/markis/ha-mqtt`
  (enforced by `goimports` local-prefixes and `gofumpt`).
- Tabs in Go, width 4. YAML/JSON 2 spaces. Max line length 140.
- Exported identifiers need doc comments starting with the name and ending
  with a period.
- Static errors at package level (`ErrX`); wrap with `fmt.Errorf`/`%w`, join
  with `errors.Join`.
- `golangci-lint` runs 80+ linters. Notably: `err113` (no dynamic errors),
  `wrapcheck` (wrap external errors), `godot`, `lll`, `gocritic`,
  `gocyclo` (15), `nestif` (5), `inamedparam` (name interface parameters).
- The `hugeParam` check threshold is raised to 256 bytes in `.golangci.yml`:
  `Options`, `Payload`, `DeviceInfo`, `Component` and `MQTTConfig` are
  deliberately passed by value.
- Test files relax `dupl`, `errcheck`, `forcetypeassert`, `gosec`, `noctx`,
  `wrapcheck`. Other linters still apply: use package-level test constants
  instead of repeated literals (`goconst`), static test errors (`err113`), and
  `t.Context()` rather than `context.WithCancel(context.Background())`.

## Testing

- Table-driven tests for helpers (`NormalizeID`, topics, config loading).
- Use fakes, never a broker or hardware: `bridge` tests implement
  `mqtt.Client` (`fakeClient`), `runner` tests implement `runner.Source[M]`
  (`fakeSource`).
- Assert behaviour that matters to the applications: retained flags, QoS,
  availability re-assertion on connect, discovery refresh only on Home
  Assistant's `online`, flattening of the state payload.
- `go test -race` needs cgo; the sandbox image has no gcc, so it fails here
  but works in CI.

## Compatibility

Both applications consume this library. When changing an exported API:

1. Update both consumers in the same change window, or add rather than
   rename.
2. Keep JSON field names stable: they are Home Assistant discovery schema, and
   a renamed field silently orphans entities in Home Assistant's registry.
3. Keep `Component` fields `omitempty` where they are optional; an empty
   `device_class` is not the same as an absent one.
4. `NormalizeID` is applied inside topic/ID helpers; passing already-normalized
   IDs must stay idempotent.

## Git Workflow

- Main branch: `main`
- Feature branches from `main`; clear, descriptive commit messages.
- CI (`.github/workflows/check.yml`) runs the `.config/hk.pkl` steps
  (golangci-lint, `go test -race`) through the shared markis/.github
  hk-check workflow on every push and pull request. Run `hk check --all`
  locally for the same result.
