package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

const (
	// supervisorMQTTURL is the Supervisor endpoint that reports the MQTT
	// service credentials.
	supervisorMQTTURL = "http://supervisor/services/mqtt"
	// supervisorTimeout bounds the Supervisor request made by the
	// context-free entry point.
	supervisorTimeout = 10 * time.Second
	// maxSupervisorErrorBody bounds how much of an error response is quoted
	// in the returned error.
	maxSupervisorErrorBody = 4 << 10
)

// Errors returned when querying the Home Assistant Supervisor API.
var (
	ErrSupervisorBadStatus = errors.New("supervisor API returned bad status")
	ErrSupervisorNoToken   = errors.New("supervisor token not found in environment")
)

// SupervisorMQTTResponse represents the response from the Supervisor API.
type SupervisorMQTTResponse struct {
	Data SupervisorMQTTData `json:"data"`
}

// SupervisorMQTTData represents the MQTT data from the Supervisor API.
type SupervisorMQTTData struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	SSL      bool   `json:"ssl"`
}

// GetMQTTFromSupervisor fetches the MQTT config from the Home Assistant
// Supervisor API with a fixed ten-second timeout.
//
// It returns ErrSupervisorNoToken when SUPERVISOR_TOKEN is unset, which lets a
// standalone deployment fall back to its own configuration file.
func GetMQTTFromSupervisor() (*MQTTConfig, error) {
	ctx, cancel := context.WithTimeout(context.Background(), supervisorTimeout)
	defer cancel()

	return GetMQTTFromSupervisorContext(ctx)
}

// GetMQTTFromSupervisorContext fetches the MQTT config from the Home Assistant
// Supervisor API, bounded by ctx instead of a fixed timeout.
func GetMQTTFromSupervisorContext(ctx context.Context) (*MQTTConfig, error) {
	token := os.Getenv("SUPERVISOR_TOKEN")
	if token == "" {
		return nil, ErrSupervisorNoToken
	}

	return fetchMQTTConfig(ctx, http.DefaultClient, supervisorMQTTURL, token)
}

// fetchMQTTConfig reads the Supervisor's MQTT service description. The client
// and URL are parameters so tests need neither a package global nor the
// production endpoint.
func fetchMQTTConfig(ctx context.Context, client *http.Client, url, token string) (*MQTTConfig, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to make request: %w", err)
	}
	// A close failure on a response body that has already been read cannot
	// change the decoded result and carries nothing the caller can act on.
	defer resp.Body.Close() //nolint:errcheck // body close after full read is not actionable

	if resp.StatusCode != http.StatusOK {
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxSupervisorErrorBody))
		if err != nil {
			return nil, fmt.Errorf("supervisor API returned status %d and failed to read response body: %w", resp.StatusCode, err)
		}
		return nil, fmt.Errorf("%w %d: %s", ErrSupervisorBadStatus, resp.StatusCode, string(body))
	}

	var mqttResp SupervisorMQTTResponse
	if err := json.NewDecoder(resp.Body).Decode(&mqttResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	mqttConfig := &MQTTConfig{
		Host:     mqttResp.Data.Host,
		Port:     mqttResp.Data.Port,
		User:     mqttResp.Data.Username,
		Password: mqttResp.Data.Password,
		TLS: TLSConfig{
			Enabled: mqttResp.Data.SSL,
		},
		// The Supervisor only exists inside Home Assistant, so the
		// integration is available by definition. A nil Enabled already
		// means enabled, so no explicit workaround is needed here.
	}

	return mqttConfig, nil
}
