package bridge

import (
	"log/slog"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"

	"github.com/markis/ha-mqtt/config"
	"github.com/markis/ha-mqtt/mqtt"
)

const (
	integrationBaseTopic = "integration"
	integrationWait      = 10 * time.Second
)

// testBroker is an in-process mochi-mqtt broker bound to a real TCP port.
type testBroker struct {
	server  *mochi.Server
	address string
}

// startTestBroker starts a broker on address ("127.0.0.1:0" picks a free port)
// and fails the test when the address is still in use.
func startTestBroker(t *testing.T, address string) *testBroker {
	t.Helper()

	server := mochi.New(&mochi.Options{Logger: slog.New(slog.DiscardHandler)})
	if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatalf("failed to add broker auth hook: %v", err)
	}

	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: address})
	if err := server.AddListener(tcp); err != nil {
		t.Fatalf("failed to bind broker to %s: %v", address, err)
	}

	go func() { _ = server.Serve() }()

	return &testBroker{server: server, address: tcp.Address()}
}

func (b *testBroker) close() {
	_ = b.server.Close()
}

// restartTestBroker starts a broker on the address of a closed one, retrying
// until the kernel releases the port.
func restartTestBroker(t *testing.T, address string) *testBroker {
	t.Helper()

	deadline := time.Now().Add(integrationWait)
	for time.Now().Before(deadline) {
		server := mochi.New(&mochi.Options{Logger: slog.New(slog.DiscardHandler)})
		if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
			t.Fatalf("failed to add broker auth hook: %v", err)
		}

		tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: address})
		if err := server.AddListener(tcp); err != nil {
			_ = server.Close()
			time.Sleep(10 * time.Millisecond)

			continue
		}

		go func() { _ = server.Serve() }()

		return &testBroker{server: server, address: tcp.Address()}
	}

	t.Fatalf("broker address %s was not released", address)
	return nil
}

func splitAddress(t *testing.T, address string) (string, int) {
	t.Helper()

	host, portString, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("failed to split broker address %q: %v", address, err)
	}

	port, err := strconv.Atoi(portString)
	if err != nil {
		t.Fatalf("failed to parse broker port %q: %v", portString, err)
	}

	return host, port
}

// newIntegrationClient connects a client to address and returns it.
func newIntegrationClient(t *testing.T, address, clientID string, options func(*mqtt.ClientConfig)) *mqtt.PahoClient {
	t.Helper()

	host, port := splitAddress(t, address)
	clientConfig := mqtt.ClientConfig{
		Host:                 host,
		Port:                 port,
		ClientID:             clientID,
		ConnectTimeout:       2 * time.Second,
		RequestTimeout:       2 * time.Second,
		MaxReconnectInterval: 100 * time.Millisecond,
	}
	if options != nil {
		options(&clientConfig)
	}

	client, err := mqtt.NewClient(&clientConfig, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}
	if err := client.Connect(); err != nil {
		t.Fatalf("Connect() failed: %v", err)
	}

	t.Cleanup(client.Disconnect)

	return client
}

// retainedPayload subscribes to topic, waits for the retained message and
// returns its payload.
func retainedPayload(t *testing.T, address, clientID, topic string) string {
	t.Helper()

	client := newIntegrationClient(t, address, clientID, nil)
	messages := make(chan string, 1)

	if err := client.Subscribe(topic, 1, func(_ string, payload []byte) {
		select {
		case messages <- string(payload):
		default:
		}
	}); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	select {
	case payload := <-messages:
		return payload
	case <-time.After(integrationWait):
		t.Fatalf("timed out waiting for a retained message on %s", topic)
		return ""
	}
}

// waitFor polls condition until it holds or the test times out.
func waitFor(t *testing.T, description string, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(integrationWait)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("timed out waiting for %s", description)
}

func TestIntegrationBridgeReconnectsAndResubscribes(t *testing.T) {
	broker := startTestBroker(t, "127.0.0.1:0")
	address := broker.address
	host, port := splitAddress(t, address)

	var refreshCount atomic.Int32

	client, err := mqtt.NewClient(&mqtt.ClientConfig{
		Host:                 host,
		Port:                 port,
		ClientID:             "integration-bridge",
		ConnectTimeout:       2 * time.Second,
		RequestTimeout:       2 * time.Second,
		MaxReconnectInterval: 100 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	bridge, err := NewWithClient(client, Options{
		MQTT:   config.MQTTConfig{Host: host, Port: port, BaseTopic: integrationBaseTopic},
		Logger: slog.New(slog.DiscardHandler),
		RefreshDiscovery: func() {
			refreshCount.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("NewWithClient() failed: %v", err)
	}
	t.Cleanup(bridge.Stop)

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	waitFor(t, "the initial discovery refresh", func() bool { return refreshCount.Load() >= 1 })

	if got := retainedPayload(t, address, "status-first", integrationBaseTopic+"/status"); got != AvailabilityOnline {
		t.Fatalf("availability = %q, want %q", got, AvailabilityOnline)
	}

	// Losing the broker fires the retained last will and drops the clean-session
	// subscription. A new broker on the same port forces Paho to reconnect.
	broker.close()
	broker = restartTestBroker(t, address)
	t.Cleanup(broker.close)

	waitFor(t, "the reconnect refresh", func() bool { return refreshCount.Load() >= 2 })

	// onConnect re-asserts retained online before refreshing, so the new broker
	// has it by the time the refresh callback has run.
	if got := retainedPayload(t, broker.address, "status-reconnect", integrationBaseTopic+"/status"); got != AvailabilityOnline {
		t.Fatalf("availability after reconnect = %q, want %q", got, AvailabilityOnline)
	}

	// Publishing Home Assistant's birth message only refreshes discovery when
	// the status subscription survived the reconnect.
	publisher := newIntegrationClient(t, broker.address, "ha-birth", nil)
	if err := publisher.Publish(config.DefaultHomeAssistantStatusTopic, AvailabilityOnline, 1, false); err != nil {
		t.Fatalf("Publish() to the Home Assistant status topic failed: %v", err)
	}

	waitFor(t, "the discovery refresh after Home Assistant's birth message", func() bool {
		return refreshCount.Load() >= 3
	})
}
