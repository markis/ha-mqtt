# ha-mqtt

Shared Home Assistant and MQTT plumbing for Go bridges.

This is the code that [csible2mqtt](https://github.com/markis/csible2mqtt) and
[rtlsdr2mqtt](https://github.com/markis/rtlsdr2mqtt) previously carried twice:
a bounded Paho client, the Home Assistant discovery payload model, the
retained availability / discovery-refresh contract, MQTT config loading with
Home Assistant Supervisor lookup, a health-check heartbeat and a decoder
supervision loop.

Device-specific logic — entity tables, protocol decoders, hardware access —
stays in the application.

## Packages

| Package | Responsibility |
| --- | --- |
| `mqtt` | Bounded Paho client: connect, publish, subscribe, TLS, last will. No Home Assistant knowledge. |
| `discovery` | Discovery/state payload types, topic and unique-ID helpers, and a `Builder` that turns an entity table into a discovery payload. |
| `config` | `MQTTConfig` / `TLSConfig` / `HomeAssistantConfig` with struct-tag defaults, config file location and loading, Supervisor MQTT lookup, verbosity validation. |
| `bridge` | Availability contract and publishing workflow: retained `offline` last will, retained `online` on every connect, discovery refresh on Home Assistant's birth message, retained state/attributes/discovery publishes, health-check heartbeat. |
| `runner` | Decoder supervision: start, restart after failure, sleep mode, health-check heartbeats and graceful shutdown. |
| `healthcheck` | The heartbeat file container health checks poll. |

## Install

```bash
go get github.com/markis/ha-mqtt
```

## Usage

An application embeds the shared MQTT settings in its own configuration:

```go
import haconfig "github.com/markis/ha-mqtt/config"

type Config struct {
	General GeneralConfig       `json:"general" yaml:"general"`
	MQTT    haconfig.MQTTConfig `json:"mqtt"    yaml:"mqtt"`
	Devices []DeviceConfig      `json:"devices" yaml:"devices"`
}
```

`config.Load` decodes JSON or YAML and applies the struct-tag defaults. When
the process runs as a Home Assistant add-on, the Supervisor's MQTT service
replaces the file's settings:

```go
path, err := haconfig.Locate(configPath, []string{
	"/data/options.json",
	"/etc/mybridge.yaml",
})
if err != nil {
	return err
}

cfg := &Config{}
if err := haconfig.Load(path, cfg); err != nil {
	return err
}

if cfg.MQTT.Host == "" {
	supervisor, supErr := haconfig.GetMQTTFromSupervisor()
	if supErr != nil && !errors.Is(supErr, haconfig.ErrSupervisorNoToken) {
		return supErr
	}
	if supervisor != nil {
		cfg.MQTT = *supervisor
		cfg.MQTT.SetDefaults("mybridge")
	}
}
```

Discovery payloads come from an entity table:

```go
payload := discovery.NewBuilder(device.Address).
	WithDevice(discovery.DeviceInfo{
		Identifiers:  "mybridge_" + discovery.NormalizeID(device.Address),
		Name:         device.Name,
		Manufacturer: "Acme",
		Model:        "Widget",
		SerialNumber: device.Address,
	}).
	WithOrigin(discovery.OriginInfo{
		Name:       "mybridge",
		SWVersion:  version.Version,
		SupportURL: "https://github.com/markis/mybridge",
	}).
	WithTopics(cfg.MQTT.BaseTopic).
	AddEntities(entities, func(_ string, component *discovery.Component) {
		component.ExpireAfter = device.ExpireAfter
	}).
	AddLastSeen().
	WithAttributesTopic(cfg.MQTT.BaseTopic, "battery_voltage").
	Build()
```

`Component` and `DeviceInfo` model the common entity and device fields.
Anything newer can be sent through `Component.Extra` or `DeviceInfo.Extra`:
both maps are merged into the marshaled object and take precedence over the
typed fields, so an application is not blocked on a library release.

Device-based discovery (`homeassistant/device/<id>/config`) requires Home
Assistant 2024.11 or later.

The bridge owns the availability contract, so the application only publishes
data:

```go
mqt, err := bridge.New(bridge.Options{
	MQTT:        cfg.MQTT,
	ClientID:    fmt.Sprintf("mybridge-%d", time.Now().Unix()),
	HealthCheck: healthcheck.New(os.Getenv("HEALTHCHECK_FILE"), logger),
})
if err != nil {
	return err
}
mqt.SetRefreshDiscovery(publishDiscovery)

if err := mqt.PublishStateValues(deviceID, snapshot, time.Now()); err != nil { ... }
if err := mqt.PublishAttributes(deviceID, attributes); err != nil { ... }
if err := mqt.PublishDiscovery(deviceID, payload); err != nil { ... }
```

The runner supervises the decoder and drives the main loop:

```go
app, err := runner.New(runner.Options[*decoder.Message]{
	Name:          "mybridge",
	Version:       version.Version,
	Source:        decoder,
	HandleMessage: handleMessage,
	OnStart:       mqt.Start,
	OnShutdown:    mqt.Stop,
	ShouldSleep:   func() bool { return decoder.AllDevicesReported() },
	SleepFor:      time.Duration(cfg.General.SleepFor) * time.Second,
	OnSleep:       decoder.ResetReportedStatus,
	HealthCheck:   healthcheck.New(os.Getenv("HEALTHCHECK_FILE"), logger),
})
if err != nil {
	return err
}

// Run owns no signal handling: hand it a context, so an application can run
// two runners, add its own shutdown trigger or drive a test. RunWithSignals is
// the convenience wrapper for a process that stops on SIGINT/SIGTERM.
return app.RunWithSignals()
```

`Run(ctx)` returns a source start or restart failure as an error, so the
process exits and its supervisor can restart it. A failed `OnStart` still runs
`OnShutdown`, which releases a partially connected bridge.

## Behaviour the bridge guarantees

- The last will is retained `offline` on the availability topic, so a crashed
  process never looks alive to Home Assistant.
- Every (re)connect re-asserts retained `online` before refreshing discovery.
  A broker disconnect fires the last will, which marks every entity
  unavailable until this happens.
- Home Assistant's birth message (`online` on its status topic) refreshes
  discovery; its will message (`offline`) does not.
- The Home Assistant status subscription is re-established on every connect:
  paho opens a clean session, so a reconnect drops it.
- State, attributes and discovery messages are retained, so a restarted Home
  Assistant sees the last known values.
- `RemoveDiscovery` clears the retained discovery payload so Home Assistant
  drops the device and its entities; `RemoveState` clears the retained state
  and attributes. Use both when a device leaves the application's config.
- `HomeAssistant.Enabled` gates the status subscription and automatic refresh.
  An unset `Enabled` means enabled, so a hand-built `MQTTConfig` behaves the
  same as a decoded file; `config.Bool(false)` opts out.

## Migrating from the duplicated `internal` packages

| Before | After |
| --- | --- |
| `internal/mqtt` | `ha-mqtt/mqtt` (`HADiscoveryPayload`, `StatePayload`, `DeviceInfo`, `OriginInfo`, `Component` moved to `discovery`) |
| `internal/discovery.GenerateDiscoveryPayload` | `discovery.NewBuilder(...).Build()` |
| `internal/discovery.GenerateDiscoveryTopic` | `discovery.ConfigTopic` |
| `internal/discovery.GenerateStateTopic` | `discovery.StateTopic` |
| `internal/discovery.GenerateAttributesTopic` | `discovery.AttributesTopic` |
| `internal/discovery.GenerateStatusTopic` | `discovery.StatusTopic` |
| `internal/discovery.SanitizeDeviceID` | `discovery.NormalizeID` |
| `internal/config.MQTTConfig`, `TLSConfig`, `HomeAssistantConfig`, `GetMQTTFromSupervisor` | same types in `ha-mqtt/config` |
| `internal/config.LoadConfig` | `config.Locate` + `config.Load` |
| `internal/config.ValidVerbosityLevels` | `config.ValidVerbosityLevels` + `config.ValidateVerbosity` |
| `BLEConfig.DeviceRetryInterval`, `SDRConfig.DeviceRetryInterval` | `config.DeviceRetryInterval` |
| controller MQTT lifecycle, health check, signal handling, sleep loop | `bridge` + `runner` + `healthcheck` |
| `pkg/version` | stays per application; pass it into `OriginInfo` and `runner.Options.Version` |

Keep the application's static errors and wrap the shared ones so existing
`errors.Is` checks keep working:

```go
var ErrConfigNotFound = haconfig.ErrConfigNotFound
```

## Development

```bash
make test          # go test -race -v ./... (includes in-process broker integration tests)
make lint          # golangci-lint run (pinned by .config/mise.toml)
make fmt           # golangci-lint fmt
make check-all     # fmt + lint + test
```

The `mqtt` and `bridge` integration tests start an in-process
[mochi-mqtt](https://github.com/mochi-mqtt/server) broker on a loopback port,
so they need no external broker or hardware.

## License

AGPL-3.0
