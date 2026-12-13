package bridge

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/markis/ha-mqtt/config"
	"github.com/markis/ha-mqtt/discovery"
	"github.com/markis/ha-mqtt/healthcheck"
	"github.com/markis/ha-mqtt/mqtt"
)

const (
	testBaseTopic  = "csi"
	testDeviceID   = "AA:BB:CC:DD:EE:FF"
	testStatusPath = "csi/status"

	objectIDReading = "reading"
)

// errBrokerDown simulates a publish failure; static for err113.
var errBrokerDown = errors.New("broker down")

// publish records one outgoing message.
type publish struct {
	topic   string
	payload any
	qos     byte
	retain  bool
}

// fakeClient is an in-memory mqtt.Client.
type fakeClient struct {
	mu sync.Mutex

	publishes      []publish
	subscriptions  map[string]mqtt.MessageHandler
	onConnect      mqtt.ConnectHandler
	onLost         mqtt.ConnectionLostHandler
	connected      bool
	connectErr     error
	publishErr     error
	subscribeErr   error
	disconnectCall int
	subscribeCalls int
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		subscriptions: make(map[string]mqtt.MessageHandler),
		connected:     true,
	}
}

func (f *fakeClient) Connect() error {
	f.mu.Lock()
	if f.connectErr != nil {
		f.mu.Unlock()
		return f.connectErr
	}
	f.connected = true
	handler := f.onConnect
	f.mu.Unlock()

	// A real client invokes its connect handler as soon as the connection is
	// up, before Connect returns. Call it without the lock held, since the
	// handler publishes and subscribes.
	if handler != nil {
		handler()
	}

	return nil
}

func (f *fakeClient) Disconnect() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected = false
	f.disconnectCall++
}

func (f *fakeClient) IsConnected() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connected
}

func (f *fakeClient) Publish(topic string, payload any, qos byte, retain bool) error {
	if f.publishErr != nil {
		return f.publishErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.publishes = append(f.publishes, publish{topic: topic, payload: payload, qos: qos, retain: retain})
	return nil
}

func (f *fakeClient) Subscribe(topic string, _ byte, handler mqtt.MessageHandler) error {
	f.mu.Lock()
	f.subscribeCalls++
	f.mu.Unlock()

	if f.subscribeErr != nil {
		return f.subscribeErr
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.subscriptions[topic] = handler
	return nil
}

func (f *fakeClient) Unsubscribe(topic string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.subscriptions, topic)
	return nil
}

func (f *fakeClient) SetOnConnectHandler(handler mqtt.ConnectHandler) {
	f.onConnect = handler
}

func (f *fakeClient) SetOnConnectionLostHandler(handler mqtt.ConnectionLostHandler) {
	f.onLost = handler
}

// publications returns the recorded messages for a topic.
func (f *fakeClient) publications(topic string) []publish {
	f.mu.Lock()
	defer f.mu.Unlock()

	var matches []publish
	for _, entry := range f.publishes {
		if entry.topic == topic {
			matches = append(matches, entry)
		}
	}
	return matches
}

// statusSubscription returns the handler registered for Home Assistant's status topic.
func (f *fakeClient) statusSubscription() mqtt.MessageHandler {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.subscriptions[config.DefaultHomeAssistantStatusTopic]
}

// subscriptionsCount returns the number of Subscribe calls attempted.
func (f *fakeClient) subscriptionsCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.subscribeCalls
}

// newTestBridge builds a Bridge around a fake client with the Home Assistant
// integration enabled unless the caller overrides it through opts.
func newTestBridge(t *testing.T, client *fakeClient, opts Options) *Bridge {
	t.Helper()

	if opts.MQTT.BaseTopic == "" {
		opts.MQTT.BaseTopic = testBaseTopic
	}
	opts.MQTT.HomeAssistant.Enabled = config.Bool(true)
	opts.Logger = slog.New(slog.DiscardHandler)

	bridge, err := NewWithClient(client, opts)
	if err != nil {
		t.Fatalf("NewWithClient() failed: %v", err)
	}

	return bridge
}

func TestNewRequiresBaseTopic(t *testing.T) {
	_, err := NewWithClient(newFakeClient(), Options{})
	if !errors.Is(err, ErrBaseTopicRequired) {
		t.Fatalf("NewWithClient() error = %v, want %v", err, ErrBaseTopicRequired)
	}
}

func TestNewDefaultsQoS(t *testing.T) {
	bridge := newTestBridge(t, newFakeClient(), Options{})

	if bridge.qos != discovery.DefaultQoS {
		t.Errorf("qos = %d, want %d", bridge.qos, discovery.DefaultQoS)
	}
}

func TestNewAcceptsQoSZero(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{QoS: QoSLevel(0)})

	if bridge.qos != 0 {
		t.Fatalf("qos = %d, want 0", bridge.qos)
	}

	if err := bridge.PublishAvailability(AvailabilityOnline); err != nil {
		t.Fatalf("PublishAvailability() failed: %v", err)
	}

	online := client.publications(testStatusPath)
	if len(online) != 1 || online[0].qos != 0 {
		t.Fatalf("availability publishes = %+v, want one at QoS 0", online)
	}
}

func TestNewRejectsInvalidQoS(t *testing.T) {
	for _, qos := range []byte{3, 42, 255} {
		t.Run(strconv.Itoa(int(qos)), func(t *testing.T) {
			_, err := NewWithClient(newFakeClient(), Options{
				MQTT: config.MQTTConfig{BaseTopic: testBaseTopic},
				QoS:  QoSLevel(qos),
			})
			if !errors.Is(err, ErrInvalidQoS) {
				t.Fatalf("NewWithClient() error = %v, want %v", err, ErrInvalidQoS)
			}
		})
	}
}

func TestSetRefreshDiscoveryIsConcurrencySafe(t *testing.T) {
	// SetRefreshDiscovery may run while Paho's callbacks refresh discovery.
	// Run both concurrently: this test is meaningful under the race detector.
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range 100 {
				bridge.SetRefreshDiscovery(func() {})
				bridge.refresh()
			}
		})
	}
	wg.Wait()
}

func TestRefreshIsSerialized(t *testing.T) {
	// onConnect and Home Assistant's birth message can both trigger a refresh;
	// the callback must never run concurrently with itself.
	client := newFakeClient()

	var inFlight, overlaps atomic.Int32
	bridge := newTestBridge(t, client, Options{
		RefreshDiscovery: func() {
			if inFlight.Add(1) != 1 {
				overlaps.Add(1)
			}
			time.Sleep(10 * time.Millisecond)
			inFlight.Add(-1)
		},
	})

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(bridge.refresh)
	}
	wg.Wait()

	if overlaps.Load() != 0 {
		t.Errorf("RefreshDiscovery overlapped %d times, want serialized invocations", overlaps.Load())
	}
}

func TestStartPublishesOnlineAndSubscribes(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	if client.statusSubscription() == nil {
		t.Fatal("Start() did not subscribe to the Home Assistant status topic")
	}
	if got := client.subscriptionsCount(); got != 1 {
		t.Errorf("subscribed %d times, want 1", got)
	}

	online := client.publications(testStatusPath)
	if len(online) != 1 {
		t.Fatalf("got %d availability publishes, want 1", len(online))
	}
	if online[0].payload != AvailabilityOnline {
		t.Errorf("payload = %v, want %q", online[0].payload, AvailabilityOnline)
	}
	if !online[0].retain || online[0].qos != discovery.DefaultQoS {
		t.Errorf("availability not retained at QoS %d: %+v", discovery.DefaultQoS, online[0])
	}
}

func TestStartDoesNotDuplicateConnectWork(t *testing.T) {
	// The connect handler already asserts availability, subscribes and
	// refreshes. Start must not repeat any of it.
	client := newFakeClient()

	refreshes := 0
	bridge := newTestBridge(t, client, Options{
		RefreshDiscovery: func() { refreshes++ },
	})

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	if got := len(client.publications(testStatusPath)); got != 1 {
		t.Errorf("availability publishes = %d, want 1", got)
	}
	if got := client.subscriptionsCount(); got != 1 {
		t.Errorf("subscribe calls = %d, want 1", got)
	}
	if refreshes != 1 {
		t.Errorf("refreshes = %d, want 1", refreshes)
	}
}

func TestStartSkipsSubscriptionWhenHomeAssistantDisabled(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})
	bridge.mqttConfig.HomeAssistant.Enabled = config.Bool(false)

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	if client.statusSubscription() != nil {
		t.Error("Start() subscribed to the status topic with the integration disabled")
	}

	// A reconnect must not subscribe either.
	client.onConnect()

	if got := client.subscriptionsCount(); got != 0 {
		t.Errorf("subscribed %d times with the integration disabled, want 0", got)
	}
}

func TestStartWithoutClientFails(t *testing.T) {
	bridge := newTestBridge(t, newFakeClient(), Options{})
	bridge.client = nil

	if err := bridge.Start(); !errors.Is(err, ErrNoClient) {
		t.Fatalf("Start() error = %v, want %v", err, ErrNoClient)
	}
}

func TestConnectReassertsAvailabilityAndRefreshesDiscovery(t *testing.T) {
	client := newFakeClient()

	var refreshes int
	bridge := newTestBridge(t, client, Options{
		RefreshDiscovery: func() { refreshes++ },
	})

	if bridge.Client() != client {
		t.Fatal("Client() did not return the injected client")
	}

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	// Start's connect handler published "online" once; a later reconnect
	// publishes it again because a broker disconnect can fire the last will.
	client.onConnect()

	if len(client.publications(testStatusPath)) != 2 {
		t.Errorf("got %d availability publishes, want 2", len(client.publications(testStatusPath)))
	}
	if refreshes != 2 {
		t.Errorf("refreshes = %d, want 2", refreshes)
	}
}

func TestSetRefreshDiscoveryReplacesCallback(t *testing.T) {
	client := newFakeClient()

	var first, second int
	bridge := newTestBridge(t, client, Options{
		RefreshDiscovery: func() { first++ },
	})
	bridge.SetRefreshDiscovery(func() { second++ })

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	client.onConnect()

	if first != 0 {
		t.Errorf("replaced callback ran %d times", first)
	}
	if second != 2 {
		t.Errorf("replacement callback ran %d times, want 2", second)
	}
}

func TestHomeAssistantStatusTriggersRefreshOnlyOnBirth(t *testing.T) {
	client := newFakeClient()

	var refreshes int
	bridge := newTestBridge(t, client, Options{
		RefreshDiscovery: func() { refreshes++ },
	})
	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	handler := client.statusSubscription()
	if handler == nil {
		t.Fatal("no status subscription")
	}

	handler(config.DefaultHomeAssistantStatusTopic, []byte(" online\n"))
	if refreshes != 2 {
		t.Errorf("refreshes after birth = %d, want 2 (connect plus birth)", refreshes)
	}

	handler(config.DefaultHomeAssistantStatusTopic, []byte("offline"))
	if refreshes != 2 {
		t.Errorf("refreshes after will = %d, want 2", refreshes)
	}
}

func TestPublishStateValuesFlattensPayload(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	lastSeen := time.Date(2024, time.January, 1, 12, 0, 0, 0, time.UTC)
	values := map[string]any{"salt_remaining": 250}

	if err := bridge.PublishStateValues(testDeviceID, values, lastSeen); err != nil {
		t.Fatalf("PublishStateValues() failed: %v", err)
	}

	entries := client.publications("csi/aa_bb_cc_dd_ee_ff/state")
	if len(entries) != 1 {
		t.Fatalf("got %d state publishes, want 1", len(entries))
	}

	payload, ok := entries[0].payload.(map[string]any)
	if !ok {
		t.Fatalf("payload type = %T, want map[string]any", entries[0].payload)
	}
	if payload["salt_remaining"] != 250 {
		t.Errorf("salt_remaining = %v, want 250", payload["salt_remaining"])
	}
	if payload["lastseen"] != "2024-01-01T12:00:00Z" {
		t.Errorf("lastseen = %v", payload["lastseen"])
	}
	if _, nested := payload["values"]; nested {
		t.Error("state payload must not nest values")
	}
	if !entries[0].retain {
		t.Error("state publish must be retained")
	}
}

func TestPublishAttributes(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	attributes := map[string]any{"last_seen": "2024-01-01T12:00:00Z"}
	if err := bridge.PublishAttributes(testDeviceID, attributes); err != nil {
		t.Fatalf("PublishAttributes() failed: %v", err)
	}

	entries := client.publications("csi/aa_bb_cc_dd_ee_ff/attributes")
	if len(entries) != 1 {
		t.Fatalf("got %d attribute publishes, want 1", len(entries))
	}
	if !entries[0].retain {
		t.Error("attributes publish must be retained")
	}
}

func TestPublishDiscovery(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	payload := discovery.NewBuilder(testDeviceID).
		WithTopics(testBaseTopic).
		AddEntities([]discovery.Entity{{ObjectID: objectIDReading, Name: "Reading", Platform: discovery.PlatformSensor}}, nil).
		Build()

	if err := bridge.PublishDiscovery(testDeviceID, payload); err != nil {
		t.Fatalf("PublishDiscovery() failed: %v", err)
	}

	entries := client.publications("homeassistant/device/aa_bb_cc_dd_ee_ff/config")
	if len(entries) != 1 {
		t.Fatalf("got %d discovery publishes, want 1", len(entries))
	}
	if !entries[0].retain {
		t.Error("discovery publish must be retained")
	}
	if _, ok := entries[0].payload.(discovery.Payload); !ok {
		t.Errorf("payload type = %T, want discovery.Payload", entries[0].payload)
	}
}

func TestPublishWrapsClientErrors(t *testing.T) {
	client := newFakeClient()
	client.publishErr = errBrokerDown

	bridge := newTestBridge(t, client, Options{})

	err := bridge.PublishState(testDeviceID, map[string]any{objectIDReading: 1})
	if !errors.Is(err, client.publishErr) {
		t.Fatalf("PublishState() error = %v, want the client error", err)
	}
}

func TestPublishTouchesHealthCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "healthy")
	health := healthcheck.New(path, slog.New(slog.DiscardHandler))

	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{HealthCheck: health})

	if err := bridge.PublishState(testDeviceID, map[string]any{objectIDReading: 1}); err != nil {
		t.Fatalf("PublishState() failed: %v", err)
	}

	if err := bridge.MarkActivity(); err != nil {
		t.Fatalf("MarkActivity() failed: %v", err)
	}

	if health.Path() != path {
		t.Errorf("health check path = %q, want %q", health.Path(), path)
	}
}

func TestPublishFailureSkipsHealthCheck(t *testing.T) {
	// A timed-out publish must surface as an error and must not mark the
	// service healthy: an unresponsive broker is not a working bridge.
	path := filepath.Join(t.TempDir(), "healthy")
	health := healthcheck.New(path, slog.New(slog.DiscardHandler))

	client := newFakeClient()
	client.publishErr = errBrokerDown

	bridge := newTestBridge(t, client, Options{HealthCheck: health})

	if err := bridge.PublishState(testDeviceID, map[string]any{objectIDReading: 1}); err == nil {
		t.Fatal("PublishState() succeeded with a failing client, want error")
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("health check file exists after a failed publish (stat error: %v)", err)
	}
}

func TestRemoveDiscoveryClearsRetainedConfigTopic(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	if err := bridge.RemoveDiscovery(testDeviceID); err != nil {
		t.Fatalf("RemoveDiscovery() failed: %v", err)
	}

	topic := discovery.ConfigTopic(config.DefaultDiscoveryPrefix, testDeviceID)
	publications := client.publications(topic)
	if len(publications) != 1 {
		t.Fatalf("got %d publishes to %s, want 1", len(publications), topic)
	}

	entry := publications[0]
	if !entry.retain {
		t.Error("discovery removal was not retained")
	}
	payload, ok := entry.payload.([]byte)
	if !ok || len(payload) != 0 {
		t.Errorf("payload = %T(%v), want an empty byte slice", entry.payload, entry.payload)
	}
}

func TestRemoveStateClearsStateAndAttributesTopics(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	if err := bridge.RemoveState(testDeviceID); err != nil {
		t.Fatalf("RemoveState() failed: %v", err)
	}

	for _, topic := range []string{
		discovery.StateTopic(testBaseTopic, testDeviceID),
		discovery.AttributesTopic(testBaseTopic, testDeviceID),
	} {
		publications := client.publications(topic)
		if len(publications) != 1 {
			t.Fatalf("got %d publishes to %s, want 1", len(publications), topic)
		}
		if !publications[0].retain {
			t.Errorf("%s was not cleared with a retained message", topic)
		}
		if payload, ok := publications[0].payload.([]byte); !ok || len(payload) != 0 {
			t.Errorf("%s payload = %T(%v), want an empty byte slice", topic, publications[0].payload, publications[0].payload)
		}
	}
}

func TestRemoveWrapsPublishErrors(t *testing.T) {
	client := newFakeClient()
	client.publishErr = errBrokerDown
	bridge := newTestBridge(t, client, Options{})

	if err := bridge.RemoveDiscovery(testDeviceID); !errors.Is(err, errBrokerDown) {
		t.Errorf("RemoveDiscovery() error = %v, want %v", err, errBrokerDown)
	}
	if err := bridge.RemoveState(testDeviceID); !errors.Is(err, errBrokerDown) {
		t.Errorf("RemoveState() error = %v, want %v", err, errBrokerDown)
	}
}

func TestStopPublishesOfflineAndDisconnects(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	bridge.Stop()

	entries := client.publications(testStatusPath)
	if len(entries) != 1 {
		t.Fatalf("got %d availability publishes, want 1", len(entries))
	}
	if entries[0].payload != AvailabilityOffline {
		t.Errorf("payload = %v, want %q", entries[0].payload, AvailabilityOffline)
	}
	if !entries[0].retain {
		t.Error("offline availability must be retained")
	}
	if client.disconnectCall != 1 {
		t.Errorf("Disconnect() calls = %d, want 1", client.disconnectCall)
	}
}

func TestStopSkipsPublishWhenDisconnected(t *testing.T) {
	client := newFakeClient()
	client.connected = false

	bridge := newTestBridge(t, client, Options{})
	bridge.Stop()

	if len(client.publications(testStatusPath)) != 0 {
		t.Error("Stop() published availability on a disconnected client")
	}
	if client.disconnectCall != 1 {
		t.Errorf("Disconnect() calls = %d, want 1", client.disconnectCall)
	}
}

func TestStopWithoutClientIsNoOp(t *testing.T) {
	bridge := newTestBridge(t, newFakeClient(), Options{})
	bridge.client = nil

	bridge.Stop()
}

func TestConnectResubscribesHomeAssistantStatus(t *testing.T) {
	client := newFakeClient()
	bridge := newTestBridge(t, client, Options{})

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed: %v", err)
	}

	if got := client.subscriptionsCount(); got != 1 {
		t.Fatalf("subscribed %d times after Start, want 1", got)
	}

	// A reconnect (paho fires onConnect again) drops the clean-session
	// subscription; it must be re-established.
	client.onConnect()

	if got := client.subscriptionsCount(); got != 2 {
		t.Errorf("subscribed %d times after reconnect, want 2", got)
	}
	if client.statusSubscription() == nil {
		t.Error("Home Assistant status subscription missing after reconnect")
	}
}

func TestSubscribeFailureIsNotFatal(t *testing.T) {
	client := newFakeClient()
	client.subscribeErr = errBrokerDown

	refreshes := 0
	bridge := newTestBridge(t, client, Options{
		RefreshDiscovery: func() { refreshes++ },
	})

	if err := bridge.Start(); err != nil {
		t.Fatalf("Start() failed on a subscribe error: %v", err)
	}

	// A reconnect retries the subscription and still refreshes discovery.
	client.onConnect()

	if got := client.subscriptionsCount(); got != 2 {
		t.Errorf("subscribe attempts = %d, want 2", got)
	}
	if refreshes != 2 {
		t.Errorf("refreshes = %d, want 2", refreshes)
	}
}
