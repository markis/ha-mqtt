package config

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	testBaseTopic  = "csi"
	testStatusPath = "csi/status"
	testHost       = "broker.local"
	testUser       = "user"
	testPassword   = "pass"
)

// testConfig embeds the shared MQTT settings the way an application does.
type testConfig struct {
	MQTT    MQTTConfig   `json:"mqtt"    yaml:"mqtt"`
	Device  testDevice   `json:"device"  yaml:"device"`
	Devices []testDevice `json:"devices" yaml:"devices"`
}

// testDevice carries a struct-tag default so Load's default handling is
// observable.
type testDevice struct {
	Name string `json:"name" yaml:"name" default:"Water Softener"`
}

func TestLocateExplicitPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("mqtt: {}"), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	got, err := Locate(path, nil)
	if err != nil {
		t.Fatalf("Locate() failed: %v", err)
	}
	if got != path {
		t.Errorf("Locate() = %q, want %q", got, path)
	}
}

func TestLocateExplicitMissingPath(t *testing.T) {
	_, err := Locate(filepath.Join(t.TempDir(), "missing.yaml"), nil)
	if !errors.Is(err, ErrConfigNotFound) {
		t.Fatalf("Locate() error = %v, want %v", err, ErrConfigNotFound)
	}
}

func TestLocateSearchPaths(t *testing.T) {
	dir := t.TempDir()
	existing := filepath.Join(dir, "options.yaml")
	if err := os.WriteFile(existing, []byte(""), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	got, err := Locate("", []string{filepath.Join(dir, "missing.json"), existing})
	if err != nil {
		t.Fatalf("Locate() failed: %v", err)
	}
	if got != existing {
		t.Errorf("Locate() = %q, want %q", got, existing)
	}
}

func TestLocateNoSearchPathExists(t *testing.T) {
	_, err := Locate("", []string{filepath.Join(t.TempDir(), "missing.yaml")})
	if !errors.Is(err, ErrConfigNotFound) {
		t.Fatalf("Locate() error = %v, want %v", err, ErrConfigNotFound)
	}
}

func TestFileExists(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(file, []byte(""), 0o600); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	tests := []struct {
		name string
		path string
		want bool
	}{
		{name: "file", path: file, want: true},
		{name: "directory", path: dir, want: false},
		{name: "missing", path: filepath.Join(dir, "missing.yaml"), want: false},
		// Stat fails with ENOTDIR, which must not panic on a nil FileInfo.
		{name: "path component is a file", path: filepath.Join(file, "config.yaml"), want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := fileExists(test.path); got != test.want {
				t.Errorf("fileExists(%q) = %v, want %v", test.path, got, test.want)
			}
		})
	}
}

func TestLoadYAMLAppliesDefaults(t *testing.T) {
	path := writeConfig(t, "config.yaml", `
mqtt:
  host: broker.local
devices:
  - name: Custom
`)

	config := &testConfig{}
	if err := Load(path, config); err != nil {
		t.Fatalf("Load() failed: %v", err)
	}

	if config.MQTT.Host != testHost {
		t.Errorf("Host = %q, want %s", config.MQTT.Host, testHost)
	}
	if config.MQTT.Port != DefaultMQTTPort {
		t.Errorf("Port = %d, want %d", config.MQTT.Port, DefaultMQTTPort)
	}
	if config.MQTT.HomeAssistant.DiscoveryPrefix != DefaultDiscoveryPrefix {
		t.Errorf("DiscoveryPrefix = %q, want %q", config.MQTT.HomeAssistant.DiscoveryPrefix, DefaultDiscoveryPrefix)
	}
	if config.MQTT.HomeAssistant.StatusTopic != DefaultHomeAssistantStatusTopic {
		t.Errorf("StatusTopic = %q, want %q", config.MQTT.HomeAssistant.StatusTopic, DefaultHomeAssistantStatusTopic)
	}
	if !config.MQTT.HomeAssistant.IsEnabled() {
		t.Error("HomeAssistant.IsEnabled() = false, want the struct-tag default true")
	}
	if config.Devices[0].Name != "Custom" {
		t.Errorf("device name = %q, want Custom", config.Devices[0].Name)
	}
}

func TestLoadJSONAppliesNestedDefaults(t *testing.T) {
	path := writeConfig(t, "options.json", `{"device": {}}`)

	config := &testConfig{}
	if err := Load(path, config); err != nil {
		t.Fatalf("Load() failed: %v", err)
	}

	if config.Device.Name != "Water Softener" {
		t.Errorf("device name = %q, want the struct-tag default", config.Device.Name)
	}
}

func TestLoadRejectsUnsupportedFormat(t *testing.T) {
	// ".js" is a JavaScript source file, not a JSON config; treating it as
	// JSON silently accepted a format the loader does not support.
	for _, name := range []string{"config.toml", "config.js"} {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, name, "")

			err := Load(path, &testConfig{})
			if !errors.Is(err, ErrUnsupportedFormat) {
				t.Fatalf("Load() error = %v, want %v", err, ErrUnsupportedFormat)
			}
		})
	}
}

func TestLoadRejectsMalformedFiles(t *testing.T) {
	tests := []struct {
		name    string
		file    string
		content string
		want    error
	}{
		{name: "json", file: "config.json", content: "{", want: ErrJSONFormat},
		{name: "yaml", file: "config.yaml", content: "mqtt: [", want: ErrYAMLFormat},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := Load(writeConfig(t, test.file, test.content), &testConfig{})
			if !errors.Is(err, test.want) {
				t.Fatalf("Load() error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	err := Load(filepath.Join(t.TempDir(), "missing.yaml"), &testConfig{})
	if !errors.Is(err, ErrFileRead) {
		t.Fatalf("Load() error = %v, want %v", err, ErrFileRead)
	}
}

func TestSetDefaults(t *testing.T) {
	config := MQTTConfig{}
	config.SetDefaults(testBaseTopic)

	if config.Port != DefaultMQTTPort {
		t.Errorf("Port = %d, want %d", config.Port, DefaultMQTTPort)
	}
	if config.BaseTopic != testBaseTopic {
		t.Errorf("BaseTopic = %q, want %q", config.BaseTopic, testBaseTopic)
	}
	if config.HomeAssistant.DiscoveryPrefix != DefaultDiscoveryPrefix {
		t.Errorf("DiscoveryPrefix = %q", config.HomeAssistant.DiscoveryPrefix)
	}
	if config.HomeAssistant.StatusTopic != DefaultHomeAssistantStatusTopic {
		t.Errorf("StatusTopic = %q", config.HomeAssistant.StatusTopic)
	}
}

func TestLoadExplicitlyDisablesHomeAssistant(t *testing.T) {
	path := writeConfig(t, "options.json", `{"mqtt": {"homeassistant": {"enabled": false}}}`)

	config := &testConfig{}
	if err := Load(path, config); err != nil {
		t.Fatalf("Load() failed: %v", err)
	}

	if config.MQTT.HomeAssistant.IsEnabled() {
		t.Error("HomeAssistant.IsEnabled() = true, want false from the config file")
	}
}

func TestHandBuiltConfigEnablesHomeAssistant(t *testing.T) {
	// bridge.New and NewWithClient explicitly support hand-built configs,
	// where the struct-tag default never runs. An unset Enabled must mean
	// enabled there too, or the bridge silently skips the status
	// subscription and never refreshes discovery after a Home Assistant
	// restart.
	config := &MQTTConfig{}
	config.SetDefaults(testBaseTopic)

	if !config.HomeAssistant.IsEnabled() {
		t.Error("HomeAssistant.IsEnabled() = false for a hand-built config, want true")
	}
}

func TestSetDefaultsKeepsDisabledHomeAssistant(t *testing.T) {
	haConfig := &MQTTConfig{HomeAssistant: HomeAssistantConfig{Enabled: Bool(false)}}
	haConfig.SetDefaults(testBaseTopic)

	if haConfig.HomeAssistant.IsEnabled() {
		t.Error("SetDefaults() re-enabled an explicitly disabled Home Assistant integration")
	}
}

func TestSetDefaultsKeepsConfiguredValues(t *testing.T) {
	config := MQTTConfig{
		Port:      8883,
		BaseTopic: "custom",
		HomeAssistant: HomeAssistantConfig{
			DiscoveryPrefix: "ha",
			StatusTopic:     "ha/status",
		},
	}
	config.SetDefaults(testBaseTopic)

	if config.Port != 8883 || config.BaseTopic != "custom" {
		t.Errorf("SetDefaults() overwrote MQTT values: %+v", config)
	}
	if config.HomeAssistant.DiscoveryPrefix != "ha" || config.HomeAssistant.StatusTopic != "ha/status" {
		t.Errorf("SetDefaults() overwrote Home Assistant values: %+v", config.HomeAssistant)
	}
}

func TestClientConfig(t *testing.T) {
	config := MQTTConfig{
		Host:         "mqtt.example.com",
		Port:         8883,
		User:         testUser,
		Password:     testPassword,
		ConnectRetry: true,
		TLS: TLSConfig{
			Enabled:  true,
			Insecure: true,
			CA:       "/path/to/ca.crt",
			Cert:     "/path/to/cert.pem",
			Keyfile:  "/path/to/key.pem",
		},
	}

	clientConfig := config.ClientConfig()

	if clientConfig.Host != "mqtt.example.com" || clientConfig.Port != 8883 {
		t.Errorf("endpoint = %s:%d", clientConfig.Host, clientConfig.Port)
	}
	if clientConfig.Username != testUser || clientConfig.Password != testPassword {
		t.Errorf("credentials = %q/%q", clientConfig.Username, clientConfig.Password)
	}
	if !clientConfig.ConnectRetry {
		t.Error("ConnectRetry not propagated")
	}
	if !clientConfig.TLSEnabled || !clientConfig.TLSInsecure {
		t.Error("TLS flags not propagated")
	}
	if clientConfig.TLSCA != "/path/to/ca.crt" || clientConfig.TLSCert != "/path/to/cert.pem" || clientConfig.TLSKey != "/path/to/key.pem" {
		t.Error("TLS files not propagated")
	}
}

func TestStatusTopic(t *testing.T) {
	config := MQTTConfig{BaseTopic: testBaseTopic}

	if got := config.StatusTopic(); got != testStatusPath {
		t.Errorf("StatusTopic() = %q, want %q", got, testStatusPath)
	}
}

func TestDeviceRetryInterval(t *testing.T) {
	tests := []struct {
		name    string
		seconds int
		want    time.Duration
	}{
		{name: "zero falls back", seconds: 0, want: DefaultDeviceRetrySeconds * time.Second},
		{name: "negative falls back", seconds: -3, want: DefaultDeviceRetrySeconds * time.Second},
		{name: "configured", seconds: 7, want: 7 * time.Second},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := DeviceRetryInterval(test.seconds); got != test.want {
				t.Errorf("DeviceRetryInterval(%d) = %v, want %v", test.seconds, got, test.want)
			}
		})
	}
}

func TestValidateVerbosity(t *testing.T) {
	for _, level := range ValidVerbosityLevels() {
		if err := ValidateVerbosity(level); err != nil {
			t.Errorf("ValidateVerbosity(%q) failed: %v", level, err)
		}
	}

	err := ValidateVerbosity("loud")
	if !errors.Is(err, ErrInvalidVerbosity) {
		t.Fatalf("ValidateVerbosity() error = %v, want %v", err, ErrInvalidVerbosity)
	}
}

func TestGetMQTTFromSupervisor(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if contentType := r.Header.Get("Content-Type"); contentType != "" {
			t.Errorf("GET request Content-Type = %q, want none", contentType)
		}
		body := fmt.Sprintf(`{"data":{"host":%q,"port":1883,"username":%q,"password":%q,"ssl":true}}`,
			testHost, testUser, testPassword)
		if _, err := w.Write([]byte(body)); err != nil {
			t.Errorf("failed to write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	config, err := fetchMQTTConfig(t.Context(), server.Client(), server.URL, "test-token")
	if err != nil {
		t.Fatalf("fetchMQTTConfig() failed: %v", err)
	}

	if config.Host != testHost || config.Port != 1883 {
		t.Errorf("endpoint = %s:%d", config.Host, config.Port)
	}
	if config.User != testUser || config.Password != testPassword {
		t.Errorf("credentials = %q/%q", config.User, config.Password)
	}
	if !config.TLS.Enabled {
		t.Error("TLS.Enabled = false, want true from ssl")
	}
}

func TestGetMQTTFromSupervisorWithoutToken(t *testing.T) {
	t.Setenv("SUPERVISOR_TOKEN", "")

	if _, err := GetMQTTFromSupervisor(); !errors.Is(err, ErrSupervisorNoToken) {
		t.Fatalf("GetMQTTFromSupervisor() error = %v, want %v", err, ErrSupervisorNoToken)
	}
}

func TestGetMQTTFromSupervisorBadStatus(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		if _, err := w.Write([]byte(`{"error":"boom"}`)); err != nil {
			t.Errorf("failed to write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	_, err := fetchMQTTConfig(t.Context(), server.Client(), server.URL, "test-token")
	if !errors.Is(err, ErrSupervisorBadStatus) {
		t.Fatalf("fetchMQTTConfig() error = %v, want %v", err, ErrSupervisorBadStatus)
	}
}

func TestFetchMQTTConfigBoundsErrorBody(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		if _, err := w.Write(bytes.Repeat([]byte("x"), 4*maxSupervisorErrorBody)); err != nil {
			t.Errorf("failed to write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)

	_, err := fetchMQTTConfig(t.Context(), server.Client(), server.URL, "test-token")
	if !errors.Is(err, ErrSupervisorBadStatus) {
		t.Fatalf("fetchMQTTConfig() error = %v, want %v", err, ErrSupervisorBadStatus)
	}
	if len(err.Error()) > maxSupervisorErrorBody+len(ErrSupervisorBadStatus.Error())+16 {
		t.Errorf("error message length = %d, want the response body limited to %d bytes", len(err.Error()), maxSupervisorErrorBody)
	}
}

// writeConfig writes a config file for Load.
func writeConfig(t *testing.T, name, content string) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("failed to write %s: %v", name, err)
	}

	return path
}
