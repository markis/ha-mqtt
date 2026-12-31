// Package config holds the MQTT and Home Assistant settings shared by
// MQTT bridges, plus the helpers that load and validate them.
//
// An application embeds MQTTConfig in its own configuration struct. The
// struct tags make creasty/defaults fill the broker port and Home Assistant
// topics when the file is decoded; SetDefaults does the same for values that
// come from the Home Assistant Supervisor or from hand-built configs.
package config

import (
	"time"

	"github.com/markis/ha-mqtt/discovery"
	"github.com/markis/ha-mqtt/mqtt"
)

// Defaults applied to unset MQTT and Home Assistant settings.
const (
	// DefaultMQTTPort is the port of an unencrypted MQTT broker.
	DefaultMQTTPort = 1883
	// DefaultDiscoveryPrefix is Home Assistant's default discovery prefix.
	DefaultDiscoveryPrefix = "homeassistant"
	// DefaultHomeAssistantStatusTopic is the topic Home Assistant announces
	// its own birth and will messages on.
	DefaultHomeAssistantStatusTopic = "homeassistant/status"
)

// DefaultDeviceRetrySeconds is the default cap for device reconnect backoff.
// Values below 1 second are rejected at load time; hand-constructed configs
// fall back to this default.
const DefaultDeviceRetrySeconds = 5

// TLSConfig holds TLS/SSL configuration for MQTT connections.
type TLSConfig struct {
	Enabled  bool   `json:"enabled"  yaml:"enabled"  default:"false"`
	Insecure bool   `json:"insecure" yaml:"insecure" default:"false"`
	CA       string `json:"ca"       yaml:"ca"       default:""`
	Cert     string `json:"cert"     yaml:"cert"     default:""`
	Keyfile  string `json:"keyfile"  yaml:"keyfile"  default:""`
}

// HomeAssistantConfig holds Home Assistant integration settings.
//
// Enabled is a pointer so that "unset" and "explicitly disabled" are
// distinguishable: a config decoded from a file gets the struct-tag default,
// while a hand-built config, where that default never runs, is still enabled
// through IsEnabled. A plain bool would silently read as disabled in the
// hand-built case and skip the status subscription.
type HomeAssistantConfig struct {
	Enabled         *bool  `json:"enabled"          yaml:"enabled"          default:"true"`
	DiscoveryPrefix string `json:"discovery_prefix" yaml:"discovery_prefix" default:"homeassistant"`
	StatusTopic     string `json:"status_topic"     yaml:"status_topic"     default:"homeassistant/status"`
}

// IsEnabled reports whether the Home Assistant integration is enabled. An
// unset Enabled means enabled, so a hand-built config matches the struct-tag
// default that a decoded config receives.
func (c HomeAssistantConfig) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// Bool returns a pointer to value, for pointer-typed settings such as
// HomeAssistantConfig.Enabled.
//
//go:fix inline
func Bool(value bool) *bool {
	return new(value)
}

// MQTTConfig holds MQTT broker and Home Assistant integration settings.
//
// BaseTopic carries no struct-tag default because it is application-specific:
// applications set it in their own defaults, and SetDefaults takes it as an
// argument.
type MQTTConfig struct {
	Host          string              `json:"host"          yaml:"host"          default:""`
	Port          int                 `json:"port"          yaml:"port"          default:"1883"`
	User          string              `json:"user"          yaml:"user"          default:""`
	Password      string              `json:"password"      yaml:"password"      default:""`
	TLS           TLSConfig           `json:"tls"           yaml:"tls"`
	BaseTopic     string              `json:"base_topic"    yaml:"base_topic"`
	HomeAssistant HomeAssistantConfig `json:"homeassistant" yaml:"homeassistant"`
	// ConnectRetry keeps retrying the initial broker connection until the
	// broker answers (or the mqtt package's retry window expires), which
	// matters while a broker is still starting.
	ConnectRetry bool `json:"connect_retry" yaml:"connect_retry" default:"false"`
}

// SetDefaults fills unset MQTT and Home Assistant fields, using baseTopic as
// the default base topic. Struct-tag defaults are only applied when a config
// file is decoded, so values that come from the Supervisor or from
// hand-constructed configs need this call.
func (c *MQTTConfig) SetDefaults(baseTopic string) {
	if c.Port == 0 {
		c.Port = DefaultMQTTPort
	}
	if c.BaseTopic == "" {
		c.BaseTopic = baseTopic
	}
	if c.HomeAssistant.DiscoveryPrefix == "" {
		c.HomeAssistant.DiscoveryPrefix = DefaultDiscoveryPrefix
	}
	if c.HomeAssistant.StatusTopic == "" {
		c.HomeAssistant.StatusTopic = DefaultHomeAssistantStatusTopic
	}
}

// ClientConfig converts the broker settings into an MQTT client
// configuration. The caller supplies the session identity and, when wanted,
// the last will: the bridge package does both.
func (c MQTTConfig) ClientConfig() mqtt.ClientConfig {
	return mqtt.ClientConfig{
		Host:         c.Host,
		Port:         c.Port,
		Username:     c.User,
		Password:     c.Password,
		TLSEnabled:   c.TLS.Enabled,
		TLSInsecure:  c.TLS.Insecure,
		TLSCA:        c.TLS.CA,
		TLSCert:      c.TLS.Cert,
		TLSKey:       c.TLS.Keyfile,
		ConnectRetry: c.ConnectRetry,
	}
}

// StatusTopic returns the retained availability topic shared by every device
// of the application.
func (c MQTTConfig) StatusTopic() string {
	return discovery.StatusTopic(c.BaseTopic)
}

// DeviceRetryInterval converts a device retry cap in seconds to a duration,
// falling back to DefaultDeviceRetrySeconds for values below 1.
func DeviceRetryInterval(seconds int) time.Duration {
	if seconds < 1 {
		return time.Duration(DefaultDeviceRetrySeconds) * time.Second
	}
	return time.Duration(seconds) * time.Second
}
