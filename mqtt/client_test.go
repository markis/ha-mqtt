package mqtt

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const (
	testClientID = "test-client"
	testHost     = "localhost"
)

func TestNewClientAppliesDefaultTimeouts(t *testing.T) {
	// Callers build ClientConfig without timeout fields; the client must
	// default them before use or every operation times out at 0s.
	config := &ClientConfig{Host: testHost, Port: 1883, ClientID: testClientID}
	logger := slog.New(slog.DiscardHandler)

	client, err := NewClient(config, logger)
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}
	pahoClient, ok := client.(*PahoClient)
	if !ok {
		t.Fatalf("NewClient() returned %T, want *PahoClient", client)
	}

	if pahoClient.config.RequestTimeout != DefaultRequestTimeout {
		t.Errorf("RequestTimeout = %v, want %v", pahoClient.config.RequestTimeout, DefaultRequestTimeout)
	}
	if pahoClient.config.ConnectTimeout != 10*time.Second {
		t.Errorf("ConnectTimeout = %v, want 10s", pahoClient.config.ConnectTimeout)
	}
	if pahoClient.config.KeepAlive != 60*time.Second {
		t.Errorf("KeepAlive = %v, want 60s", pahoClient.config.KeepAlive)
	}
}

func TestNewClientRejectsMissingCACertificate(t *testing.T) {
	config := &ClientConfig{
		Host:       "localhost",
		Port:       8883,
		ClientID:   testClientID,
		TLSEnabled: true,
		TLSCA:      "/nonexistent/ca.crt",
	}

	if _, err := NewClient(config, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("NewClient() succeeded with a missing CA certificate, want error")
	}
}

func TestNewClientRejectsUnparsableCACertificate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, []byte("not a certificate"), 0o600); err != nil {
		t.Fatalf("failed to write CA file: %v", err)
	}

	config := &ClientConfig{
		Host:       "localhost",
		Port:       8883,
		ClientID:   testClientID,
		TLSEnabled: true,
		TLSCA:      path,
	}

	if _, err := NewClient(config, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("NewClient() succeeded with an unparsable CA certificate, want error")
	}
}

func TestNewClientDefaultsNilLogger(t *testing.T) {
	config := &ClientConfig{Host: testHost, Port: 1883, ClientID: testClientID}

	client, err := NewClient(config, nil)
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	if client == nil {
		t.Fatal("NewClient() returned a nil client")
	}
}
