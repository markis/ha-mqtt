package mqtt

import (
	"errors"
	"log/slog"
	"testing"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const (
	testWildcardFilter = "bridge/+/command"
	testConcreteTopic  = "bridge/lamp/command"
)

// fakePahoClient records the per-subscription callbacks so tests can deliver
// messages the way Paho's router would.
type fakePahoClient struct {
	callbacks map[string]mqtt.MessageHandler
	// connectToken overrides the token Connect returns, so a test can make
	// the initial connection time out.
	connectToken mqtt.Token
	// disconnectCalls counts Disconnect calls, including the one Connect makes
	// when it abandons a timed-out attempt.
	disconnectCalls int
	// connected reports the state Publish checks before using the broker.
	connected bool
	// publishCalls counts messages handed to Paho.
	publishCalls int
	// subscribeErr and unsubscribeErr make the corresponding call fail like a
	// broker timeout does, without registering or removing a route.
	subscribeErr   error
	unsubscribeErr error
}

func newFakePahoClient() *fakePahoClient {
	return &fakePahoClient{callbacks: make(map[string]mqtt.MessageHandler), connected: true}
}

func (f *fakePahoClient) IsConnected() bool      { return f.connected }
func (f *fakePahoClient) IsConnectionOpen() bool { return f.connected }

func (f *fakePahoClient) Connect() mqtt.Token {
	if f.connectToken != nil {
		return f.connectToken
	}

	return fakeToken{completed: true}
}

func (f *fakePahoClient) Disconnect(uint) { f.disconnectCalls++ }

func (f *fakePahoClient) Publish(string, byte, bool, any) mqtt.Token {
	f.publishCalls++

	return fakeToken{completed: true}
}

func (f *fakePahoClient) Subscribe(topic string, _ byte, callback mqtt.MessageHandler) mqtt.Token {
	if f.subscribeErr != nil {
		return fakeToken{completed: true, err: f.subscribeErr}
	}

	f.callbacks[topic] = callback

	return fakeToken{completed: true}
}

func (f *fakePahoClient) SubscribeMultiple(map[string]byte, mqtt.MessageHandler) mqtt.Token {
	return fakeToken{completed: true}
}

func (f *fakePahoClient) Unsubscribe(topics ...string) mqtt.Token {
	if f.unsubscribeErr != nil {
		return fakeToken{completed: true, err: f.unsubscribeErr}
	}

	for _, topic := range topics {
		delete(f.callbacks, topic)
	}

	return fakeToken{completed: true}
}

func (f *fakePahoClient) AddRoute(string, mqtt.MessageHandler) {}
func (f *fakePahoClient) DeleteRoute(string)                   {}

func (f *fakePahoClient) OptionsReader() mqtt.ClientOptionsReader {
	return mqtt.ClientOptionsReader{}
}

// fakeMessage is a received MQTT message as Paho would hand it to a callback.
type fakeMessage struct {
	topic   string
	payload []byte
}

func (f fakeMessage) Duplicate() bool   { return false }
func (f fakeMessage) Qos() byte         { return 0 }
func (f fakeMessage) Retained() bool    { return false }
func (f fakeMessage) Topic() string     { return f.topic }
func (f fakeMessage) MessageID() uint16 { return 0 }
func (f fakeMessage) Payload() []byte   { return f.payload }
func (f fakeMessage) Ack()              {}

// newTestClient returns a PahoClient backed by fakePahoClient.
func newTestClient(fake *fakePahoClient) *PahoClient {
	return &PahoClient{
		client:        fake,
		config:        ClientConfig{RequestTimeout: DefaultRequestTimeout},
		logger:        slog.New(slog.DiscardHandler),
		subscriptions: make(map[string]struct{}),
	}
}

func TestSubscribeDeliversWildcardMessages(t *testing.T) {
	const payload = "on"

	fake := newFakePahoClient()
	client := newTestClient(fake)

	var gotTopic string
	var gotPayload []byte
	err := client.Subscribe(testWildcardFilter, 1, func(topic string, payload []byte) {
		gotTopic = topic
		gotPayload = payload
	})
	if err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	callback, ok := fake.callbacks[testWildcardFilter]
	if !ok {
		t.Fatalf("Subscribe() registered no callback for filter %q", testWildcardFilter)
	}
	callback(nil, fakeMessage{topic: testConcreteTopic, payload: []byte(payload)})

	if gotTopic != testConcreteTopic {
		t.Errorf("handler topic = %q, want concrete topic %q", gotTopic, testConcreteTopic)
	}
	if string(gotPayload) != payload {
		t.Errorf("handler payload = %q, want %q", gotPayload, payload)
	}
}

func TestUnsubscribeStopsDelivery(t *testing.T) {
	fake := newFakePahoClient()
	client := newTestClient(fake)

	calls := 0
	err := client.Subscribe(testWildcardFilter, 0, func(string, []byte) { calls++ })
	if err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}
	callback := fake.callbacks[testWildcardFilter]

	if err := client.Unsubscribe(testWildcardFilter); err != nil {
		t.Fatalf("Unsubscribe() failed: %v", err)
	}

	// A message already queued by Paho can still reach the stale callback, so
	// dispatch must not invoke a handler that was unsubscribed.
	callback(nil, fakeMessage{topic: testConcreteTopic})
	if calls != 0 {
		t.Errorf("handler called %d times after Unsubscribe(), want 0", calls)
	}
}

func TestSubscribeFailureLeavesNoActiveFilter(t *testing.T) {
	fake := newFakePahoClient()
	fake.subscribeErr = errBrokerRefused
	client := newTestClient(fake)

	err := client.Subscribe(testWildcardFilter, 1, func(string, []byte) {})
	if !errors.Is(err, errBrokerRefused) {
		t.Fatalf("Subscribe() error = %v, want %v", err, errBrokerRefused)
	}

	client.subscriptionsMux.RLock()
	_, active := client.subscriptions[testWildcardFilter]
	client.subscriptionsMux.RUnlock()

	if active {
		t.Error("failed Subscribe() left the filter active")
	}
	if _, ok := fake.callbacks[testWildcardFilter]; ok {
		t.Error("failed Subscribe() left a Paho callback registered")
	}
}

func TestUnsubscribeFailureKeepsDelivery(t *testing.T) {
	fake := newFakePahoClient()
	client := newTestClient(fake)

	calls := 0
	if err := client.Subscribe(testWildcardFilter, 0, func(string, []byte) { calls++ }); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	fake.unsubscribeErr = errBrokerRefused

	err := client.Unsubscribe(testWildcardFilter)
	if !errors.Is(err, errBrokerRefused) {
		t.Fatalf("Unsubscribe() error = %v, want %v", err, errBrokerRefused)
	}

	// The broker still delivers on the subscription, so the handler must stay
	// reachable instead of silently dropping those messages.
	fake.callbacks[testWildcardFilter](nil, fakeMessage{topic: testConcreteTopic})
	if calls != 1 {
		t.Errorf("handler called %d times after a failed Unsubscribe(), want 1", calls)
	}
}

func TestSubscribeReplacesHandlerForSameFilter(t *testing.T) {
	fake := newFakePahoClient()
	client := newTestClient(fake)

	var oldCalls, newCalls int
	if err := client.Subscribe(testWildcardFilter, 0, func(string, []byte) { oldCalls++ }); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}
	if err := client.Subscribe(testWildcardFilter, 0, func(string, []byte) { newCalls++ }); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	fake.callbacks[testWildcardFilter](nil, fakeMessage{topic: testConcreteTopic})

	if oldCalls != 0 {
		t.Errorf("replaced handler called %d times, want 0", oldCalls)
	}
	if newCalls != 1 {
		t.Errorf("replacement handler called %d times, want 1", newCalls)
	}
}
