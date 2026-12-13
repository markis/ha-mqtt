package mqtt

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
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

	pahoClient, err := NewClient(config, logger)
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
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
	if pahoClient.config.MaxReconnectInterval != DefaultMaxReconnectInterval {
		t.Errorf("MaxReconnectInterval = %v, want %v", pahoClient.config.MaxReconnectInterval, DefaultMaxReconnectInterval)
	}
	if pahoClient.config.ConnectRetryInterval != DefaultConnectRetryInterval {
		t.Errorf("ConnectRetryInterval = %v, want %v", pahoClient.config.ConnectRetryInterval, DefaultConnectRetryInterval)
	}
	if pahoClient.config.ConnectRetryTimeout != DefaultConnectRetryTimeout {
		t.Errorf("ConnectRetryTimeout = %v, want %v", pahoClient.config.ConnectRetryTimeout, DefaultConnectRetryTimeout)
	}
}

func TestNewClientDoesNotMutateConfig(t *testing.T) {
	config := &ClientConfig{Host: testHost, ClientID: testClientID}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	if config.Port != 0 || config.KeepAlive != 0 || config.ConnectTimeout != 0 || config.RequestTimeout != 0 {
		t.Errorf("NewClient() mutated the caller's config: %+v", *config)
	}

	if client.config.Port != DefaultPort {
		t.Errorf("client port = %d, want %d", client.config.Port, DefaultPort)
	}
}

func TestNewClientDefaultsTLSPort(t *testing.T) {
	config := &ClientConfig{Host: testHost, ClientID: testClientID, TLSEnabled: true}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	if client.config.Port != DefaultTLSPort {
		t.Errorf("TLS client port = %d, want %d", client.config.Port, DefaultTLSPort)
	}
}

func TestNewClientRejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		name   string
		config *ClientConfig
		want   error
	}{
		{name: "nil config", config: nil, want: ErrNilConfig},
		{name: "empty host", config: &ClientConfig{Port: 1883}, want: ErrHostRequired},
		{name: "port too high", config: &ClientConfig{Host: testHost, Port: 70000}, want: ErrInvalidPort},
		{name: "negative port", config: &ClientConfig{Host: testHost, Port: -1}, want: ErrInvalidPort},
		{
			name:   "certificate without key",
			config: &ClientConfig{Host: testHost, Port: 8883, TLSEnabled: true, TLSCert: "client.crt"},
			want:   ErrIncompleteTLSKeyPair,
		},
		{
			name:   "key without certificate",
			config: &ClientConfig{Host: testHost, Port: 8883, TLSEnabled: true, TLSKey: "client.key"},
			want:   ErrIncompleteTLSKeyPair,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewClient(test.config, slog.New(slog.DiscardHandler))
			if !errors.Is(err, test.want) {
				t.Fatalf("NewClient() error = %v, want %v", err, test.want)
			}
		})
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

// errBrokerRefused simulates a broker error on a token; static for err113.
var errBrokerRefused = errors.New("connection refused")

// fakeToken is a paho token that either completed or timed out.
type fakeToken struct {
	completed bool
	err       error
	// done, when set, completes the token when it is closed, so a test can
	// model a connect that succeeds after ConnectTimeout.
	done <-chan struct{}
}

func (f fakeToken) Wait() bool { return true }

func (f fakeToken) WaitTimeout(timeout time.Duration) bool {
	if f.done == nil {
		return f.completed
	}

	select {
	case <-f.done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (f fakeToken) Done() <-chan struct{} { return nil }
func (f fakeToken) Error() error          { return f.err }

func TestConnectTimeoutAbandonsTheAttempt(t *testing.T) {
	config := &ClientConfig{
		Host:           testHost,
		Port:           1883,
		ClientID:       testClientID,
		ConnectTimeout: time.Millisecond,
	}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	broker.connectToken = fakeToken{completed: false}
	client.client = broker

	if err := client.Connect(); !errors.Is(err, ErrConnectTimeout) {
		t.Fatalf("Connect() error = %v, want %v", err, ErrConnectTimeout)
	}
	if broker.disconnectCalls != 1 {
		t.Errorf("Disconnect calls = %d, want 1 so the background attempt stops", broker.disconnectCalls)
	}
}

func TestConnectRetryWaitsPastConnectTimeout(t *testing.T) {
	// With retry enabled the token only completes when the broker answers, so
	// the wait must be bounded by ConnectRetryTimeout rather than
	// ConnectTimeout; otherwise Disconnect aborts the retry loop first.
	config := &ClientConfig{
		Host:                testHost,
		Port:                1883,
		ClientID:            testClientID,
		ConnectTimeout:      20 * time.Millisecond,
		ConnectRetry:        true,
		ConnectRetryTimeout: 2 * time.Second,
	}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	done := make(chan struct{})
	broker.connectToken = fakeToken{done: done}
	client.client = broker

	go func() {
		time.Sleep(100 * time.Millisecond)
		close(done)
	}()

	if err := client.Connect(); err != nil {
		t.Fatalf("Connect() error = %v, want nil after retrying past ConnectTimeout", err)
	}
	if broker.disconnectCalls != 0 {
		t.Errorf("Disconnect calls = %d, want 0 while retrying", broker.disconnectCalls)
	}
}

func TestConnectRetryTimeoutAbandonsTheAttempt(t *testing.T) {
	config := &ClientConfig{
		Host:                testHost,
		Port:                1883,
		ClientID:            testClientID,
		ConnectTimeout:      time.Hour,
		ConnectRetry:        true,
		ConnectRetryTimeout: 50 * time.Millisecond,
	}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	broker.connectToken = fakeToken{}
	client.client = broker

	start := time.Now()

	err = client.Connect()
	if !errors.Is(err, ErrConnectTimeout) {
		t.Fatalf("Connect() error = %v, want %v", err, ErrConnectTimeout)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("Connect() waited %v, want about ConnectRetryTimeout", elapsed)
	}
	if broker.disconnectCalls != 1 {
		t.Errorf("Disconnect calls = %d, want 1 so the retry loop stops", broker.disconnectCalls)
	}
}

func TestPublishFailsFastWhenDisconnected(t *testing.T) {
	config := &ClientConfig{
		Host:           testHost,
		Port:           1883,
		ClientID:       testClientID,
		RequestTimeout: time.Hour,
	}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	broker.connected = false
	client.client = broker

	start := time.Now()

	err = client.Publish(testConcreteTopic, "state", 1, true)
	if !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Publish() error = %v, want %v", err, ErrNotConnected)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Publish() took %v while disconnected, want an immediate error", elapsed)
	}
	if broker.publishCalls != 0 {
		t.Errorf("Paho Publish calls = %d, want 0 while disconnected", broker.publishCalls)
	}
}

func TestPublishSucceedsWhenConnected(t *testing.T) {
	config := &ClientConfig{Host: testHost, Port: 1883, ClientID: testClientID}

	client, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	client.client = broker

	if err := client.Publish(testConcreteTopic, "state", 1, true); err != nil {
		t.Fatalf("Publish() error = %v, want nil", err)
	}
	if broker.publishCalls != 1 {
		t.Errorf("Paho Publish calls = %d, want 1", broker.publishCalls)
	}
}

func TestPublishRejectsInvalidQoS(t *testing.T) {
	client, err := NewClient(&ClientConfig{Host: testHost, Port: 1883, ClientID: testClientID}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	client.client = broker

	for _, qos := range []byte{3, 42, 255} {
		err := client.Publish(testConcreteTopic, "value", qos, false)
		if !errors.Is(err, ErrInvalidQoS) {
			t.Errorf("Publish(qos=%d) error = %v, want %v", qos, err, ErrInvalidQoS)
		}
	}

	if broker.publishCalls != 0 {
		t.Errorf("Paho Publish calls = %d, want 0 for invalid QoS levels", broker.publishCalls)
	}
}

func TestSubscribeRejectsInvalidQoS(t *testing.T) {
	client, err := NewClient(&ClientConfig{Host: testHost, Port: 1883, ClientID: testClientID}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	broker := newFakePahoClient()
	client.client = broker

	err = client.Subscribe(testWildcardFilter, 3, func(string, []byte) {})
	if !errors.Is(err, ErrInvalidQoS) {
		t.Fatalf("Subscribe() error = %v, want %v", err, ErrInvalidQoS)
	}
	if _, ok := broker.callbacks[testWildcardFilter]; ok {
		t.Error("Subscribe() registered a route for an invalid QoS")
	}

	client.subscriptionsMux.RLock()
	_, active := client.subscriptions[testWildcardFilter]
	client.subscriptionsMux.RUnlock()
	if active {
		t.Error("Subscribe() left the filter active for an invalid QoS")
	}
}

func TestConnectionHandlersAreConcurrencySafe(t *testing.T) {
	// Paho invokes the wrapped handlers from its own goroutines while the
	// application installs replacements. Run both concurrently: this test is
	// meaningful under the race detector.
	config := &ClientConfig{Host: testHost, Port: 1883, ClientID: testClientID}

	pahoClient, err := NewClient(config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range 100 {
				pahoClient.SetOnConnectHandler(func() {})
				pahoClient.onConnectHandler(nil)
				pahoClient.SetOnConnectionLostHandler(func(_ error) {})
				pahoClient.onConnectionLostHandler(nil, errBrokerRefused)
			}
		})
	}
	wg.Wait()
}

func TestBrokerURL(t *testing.T) {
	tests := []struct {
		name string
		host string
		port int
		tls  bool
		want string
	}{
		{name: "plaintext", host: testHost, port: 1883, want: "tcp://localhost:1883"},
		{name: "tls", host: testHost, port: 8883, tls: true, want: "ssl://localhost:8883"},
		{name: "ipv6 plaintext", host: "::1", port: 1883, want: "tcp://[::1]:1883"},
		{name: "ipv6 tls", host: "2001:db8::1", port: 8883, tls: true, want: "ssl://[2001:db8::1]:8883"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := &ClientConfig{Host: test.host, Port: test.port, TLSEnabled: test.tls}
			if got := brokerURL(config); got != test.want {
				t.Errorf("brokerURL() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestWaitForBroker(t *testing.T) {
	t.Run("completed", func(t *testing.T) {
		if err := waitForBroker(fakeToken{completed: true}, time.Second); err != nil {
			t.Errorf("waitForBroker() = %v, want nil", err)
		}
	})

	t.Run("broker error", func(t *testing.T) {
		err := waitForBroker(fakeToken{completed: true, err: errBrokerRefused}, time.Second)
		if !errors.Is(err, errBrokerRefused) {
			t.Errorf("waitForBroker() = %v, want %v", err, errBrokerRefused)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		// A token that never completes must surface the timeout instead of
		// returning nil as if the operation had succeeded.
		err := waitForBroker(fakeToken{completed: false}, time.Second)
		if !errors.Is(err, ErrBrokerTimeout) {
			t.Errorf("waitForBroker() = %v, want %v", err, ErrBrokerTimeout)
		}
	})
}
