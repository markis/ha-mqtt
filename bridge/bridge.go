// Package bridge connects an application's readings to Home Assistant over
// MQTT.
//
// A Bridge owns the availability contract and the discovery refresh triggers
// that every MQTT bridge needs:
//
//   - the retained last will is "offline", so a crashed process never looks
//     alive to Home Assistant;
//   - every (re)connect re-asserts retained "online" availability before
//     refreshing discovery;
//   - Home Assistant's birth message ("online" on its status topic) triggers a
//     discovery refresh, while its will message ("offline") does not;
//   - state, attributes and discovery messages are published retained, so a
//     restarted Home Assistant sees the last known values.
package bridge

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/markis/ha-mqtt/config"
	"github.com/markis/ha-mqtt/discovery"
	"github.com/markis/ha-mqtt/healthcheck"
	"github.com/markis/ha-mqtt/mqtt"
)

// Availability payloads published on the retained status topic. Home
// Assistant maps a whole device to "online" or "offline" based on the last
// retained value it received.
const (
	AvailabilityOnline  = "online"
	AvailabilityOffline = "offline"
)

// Errors returned by the Bridge constructors and Start.
var (
	// ErrBaseTopicRequired is returned when the MQTT settings carry no base
	// topic, which would address the availability topic as "/status".
	ErrBaseTopicRequired = errors.New("mqtt base topic must be specified")
	// ErrNoClient is returned by Start when the Bridge was built without an
	// MQTT client.
	ErrNoClient = errors.New("bridge has no MQTT client")
	// ErrInvalidQoS is returned when Options.QoS is not 0, 1 or 2. It is the
	// same error the mqtt client returns, so errors.Is matches either.
	ErrInvalidQoS = mqtt.ErrInvalidQoS
)

// Options configures a Bridge.
type Options struct {
	// MQTT holds the broker connection and Home Assistant settings. BaseTopic
	// is required. It is ignored by NewWithClient, which only uses the Home
	// Assistant settings for topics.
	MQTT config.MQTTConfig
	// ClientID identifies the MQTT session and should be unique per instance.
	ClientID string
	// QoS is the QoS of every published message. Nil means
	// discovery.DefaultQoS; use QoSLevel to select a level explicitly, since
	// a plain zero-valued byte cannot express "unset" and QoS 0 separately.
	QoS *byte
	// Logger receives connection and publishing diagnostics. Nil means
	// slog.Default().
	Logger *slog.Logger
	// HealthCheck is touched whenever a message is published. Nil disables it.
	HealthCheck *healthcheck.File
	// RefreshDiscovery is invoked after every connect and whenever Home
	// Assistant reports itself online, so the application can republish its
	// retained discovery payloads.
	RefreshDiscovery func()
}

// QoSLevel returns a pointer to level, for Options.QoS.
//
//go:fix inline
func QoSLevel(level byte) *byte {
	return new(level)
}

// Bridge publishes state, attributes and discovery messages and keeps the
// broker's view of the application's availability accurate.
type Bridge struct {
	client      mqtt.Client
	mqttConfig  config.MQTTConfig
	qos         byte
	logger      *slog.Logger
	healthCheck *healthcheck.File

	// refreshDiscovery is installed before Start and may be replaced later,
	// while Paho callbacks read it, so both sides take the lock.
	refreshDiscovery    func()
	refreshDiscoveryMux sync.RWMutex
	// refreshMux serializes calls to refreshDiscovery: onConnect and Home
	// Assistant's birth message arrive on different Paho goroutines, and
	// ordered delivery is disabled, so the callback could otherwise run
	// concurrently.
	refreshMux sync.Mutex
}

// New creates a Bridge and its MQTT client, including the retained "offline"
// last will.
func New(opts Options) (*Bridge, error) {
	opts.MQTT.SetDefaults(opts.MQTT.BaseTopic)

	bridge, err := newBridge(opts)
	if err != nil {
		return nil, err
	}

	clientConfig := opts.MQTT.ClientConfig()
	clientConfig.ClientID = opts.ClientID
	clientConfig.WillTopic = opts.MQTT.StatusTopic()
	clientConfig.WillPayload = AvailabilityOffline
	clientConfig.WillQoS = bridge.qos
	clientConfig.WillRetain = true

	client, err := mqtt.NewClient(&clientConfig, bridge.logger)
	if err != nil {
		return nil, fmt.Errorf("failed to create MQTT client: %w", err)
	}
	bridge.client = client

	return bridge, nil
}

// NewWithClient creates a Bridge around an existing MQTT client, which lets
// callers inject a fake or share a connection. The client must invoke the
// connect handler that Start installs on the initial connection and on every
// reconnect, because that handler owns availability, the Home Assistant status
// subscription and the discovery refresh. mqtt.PahoClient does this.
func NewWithClient(client mqtt.Client, opts Options) (*Bridge, error) {
	opts.MQTT.SetDefaults(opts.MQTT.BaseTopic)

	bridge, err := newBridge(opts)
	if err != nil {
		return nil, err
	}
	bridge.client = client

	return bridge, nil
}

// newBridge validates the options shared by both constructors.
func newBridge(opts Options) (*Bridge, error) {
	if opts.MQTT.BaseTopic == "" {
		return nil, ErrBaseTopicRequired
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	qos := byte(discovery.DefaultQoS)
	if opts.QoS != nil {
		qos = *opts.QoS
	}

	if qos > 2 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidQoS, qos)
	}

	return &Bridge{
		mqttConfig:       opts.MQTT,
		qos:              qos,
		logger:           logger,
		healthCheck:      opts.HealthCheck,
		refreshDiscovery: opts.RefreshDiscovery,
	}, nil
}

// Client returns the underlying MQTT client, for subscriptions the
// application owns.
func (b *Bridge) Client() mqtt.Client {
	return b.client
}

// SetRefreshDiscovery installs the callback that republishes discovery
// payloads. It runs after every connect and on Home Assistant's birth message.
// Both arrive on Paho goroutines, but invocations are serialized, so the
// callback never runs concurrently with itself.
func (b *Bridge) SetRefreshDiscovery(refresh func()) {
	b.refreshDiscoveryMux.Lock()
	b.refreshDiscovery = refresh
	b.refreshDiscoveryMux.Unlock()
}

// Start installs the connection handlers and connects to the broker.
//
// Availability and the Home Assistant status subscription are established by
// onConnect, not here: installing and asserting them in both places sent two
// SUBSCRIBE packets and two "online" publishes on every initial connection,
// racing each other. The client must invoke the connect handler on the initial
// connection and on every reconnect; mqtt.PahoClient does, and a client passed
// to NewWithClient must do the same.
//
// Only a failed initial connection is an error: subscribing and publishing
// inside onConnect degrade to warnings because every later reconnect retries
// them.
func (b *Bridge) Start() error {
	if b.client == nil {
		return ErrNoClient
	}

	b.client.SetOnConnectHandler(b.onConnect)
	b.client.SetOnConnectionLostHandler(b.onConnectionLost)

	if err := b.client.Connect(); err != nil {
		return fmt.Errorf("failed to connect to MQTT broker: %w", err)
	}

	return nil
}

// subscribeHomeAssistantStatus subscribes to Home Assistant's birth and will
// messages. Paho opens a clean session by default, so the subscription lives
// only as long as the connection and must be re-established on every connect.
func (b *Bridge) subscribeHomeAssistantStatus() {
	if !b.mqttConfig.HomeAssistant.IsEnabled() {
		return
	}

	if err := b.client.Subscribe(b.mqttConfig.HomeAssistant.StatusTopic, b.qos, b.onHomeAssistantStatus); err != nil {
		b.logger.Warn("Failed to subscribe to Home Assistant status topic",
			"topic", b.mqttConfig.HomeAssistant.StatusTopic, "error", err)
	}
}

// Stop publishes retained "offline" availability and disconnects. Publishing
// is skipped when the broker is already unreachable, because the last will
// covers that case.
func (b *Bridge) Stop() {
	if b.client == nil {
		return
	}

	if b.client.IsConnected() {
		if err := b.PublishAvailability(AvailabilityOffline); err != nil {
			b.logger.Debug("Failed to publish offline status", "error", err)
		}
	}

	b.client.Disconnect()
}

// PublishAvailability publishes retained availability. Callers usually pass
// AvailabilityOnline or AvailabilityOffline.
func (b *Bridge) PublishAvailability(status string) error {
	topic := b.mqttConfig.StatusTopic()
	if err := b.publish(topic, status); err != nil {
		return fmt.Errorf("failed to publish %q availability to %s: %w", status, topic, err)
	}

	b.logger.Debug("Published availability status", "topic", topic, "status", status)
	return nil
}

// PublishState publishes a retained state payload. The payload is marshaled
// as JSON unless it is a string or byte slice.
func (b *Bridge) PublishState(deviceID string, payload any) error {
	topic := discovery.StateTopic(b.mqttConfig.BaseTopic, deviceID)
	if err := b.publish(topic, payload); err != nil {
		return fmt.Errorf("failed to publish state: %w", err)
	}
	return nil
}

// PublishStateValues publishes retained state built from entity values plus
// the last-seen timestamp, flattened to the payload root.
func (b *Bridge) PublishStateValues(deviceID string, values map[string]any, lastSeen time.Time) error {
	payload := discovery.StatePayload{
		Values:   values,
		LastSeen: lastSeen.Format(time.RFC3339),
	}

	return b.PublishState(deviceID, payload.TopLevel())
}

// PublishAttributes publishes the retained attributes payload of a device.
func (b *Bridge) PublishAttributes(deviceID string, attributes map[string]any) error {
	topic := discovery.AttributesTopic(b.mqttConfig.BaseTopic, deviceID)
	if err := b.publish(topic, attributes); err != nil {
		return fmt.Errorf("failed to publish attributes: %w", err)
	}
	return nil
}

// PublishDiscovery publishes the retained discovery payload of a device to
// its discovery config topic.
func (b *Bridge) PublishDiscovery(deviceID string, payload discovery.Payload) error {
	topic := discovery.ConfigTopic(b.mqttConfig.HomeAssistant.DiscoveryPrefix, deviceID)
	if err := b.publish(topic, payload); err != nil {
		return fmt.Errorf("failed to publish discovery for %s: %w", deviceID, err)
	}

	b.logger.Debug("Published discovery", "device", deviceID, "topic", topic)
	return nil
}

// RemoveDiscovery clears a device's retained discovery payload, so Home
// Assistant removes the device and its entities from the registry. It does not
// touch the state or attributes topics; call RemoveState for those.
func (b *Bridge) RemoveDiscovery(deviceID string) error {
	topic := discovery.ConfigTopic(b.mqttConfig.HomeAssistant.DiscoveryPrefix, deviceID)
	if err := b.clearRetained(topic); err != nil {
		return fmt.Errorf("failed to remove discovery for %s: %w", deviceID, err)
	}

	b.logger.Debug("Removed discovery", "device", deviceID, "topic", topic)
	return nil
}

// RemoveState clears a device's retained state and attributes payloads. Call it
// with RemoveDiscovery when a device is dropped from the application's config;
// otherwise Home Assistant keeps showing the last retained values.
func (b *Bridge) RemoveState(deviceID string) error {
	topics := []string{
		discovery.StateTopic(b.mqttConfig.BaseTopic, deviceID),
		discovery.AttributesTopic(b.mqttConfig.BaseTopic, deviceID),
	}

	for _, topic := range topics {
		if err := b.clearRetained(topic); err != nil {
			return fmt.Errorf("failed to clear state of %s: %w", deviceID, err)
		}
	}

	b.logger.Debug("Removed state", "device", deviceID)
	return nil
}

// MarkActivity touches the health check file, if one is configured.
func (b *Bridge) MarkActivity() error {
	if err := b.healthCheck.Touch(); err != nil {
		return fmt.Errorf("failed to update health check: %w", err)
	}
	return nil
}

// publish publishes retained at the bridge's QoS and marks the application
// healthy.
func (b *Bridge) publish(topic string, payload any) error {
	if err := b.client.Publish(topic, payload, b.qos, true); err != nil {
		// Callers add the operation and topic context.
		return err
	}

	if err := b.healthCheck.Touch(); err != nil {
		b.logger.Warn("Failed to write health check", "error", err)
	}

	return nil
}

// clearRetained publishes an empty retained payload, which is how MQTT deletes
// a retained message. An empty byte slice is the only accident-proof way to
// express it: a nil payload would be JSON-encoded as "null".
func (b *Bridge) clearRetained(topic string) error {
	return b.publish(topic, []byte{})
}

// onConnect re-asserts availability and re-establishes the Home Assistant
// status subscription. A broker disconnect fires the last will and marks every
// entity unavailable, and paho starts a clean session, so the subscription is
// gone as well. Both are restored here, before refreshing discovery, so a later
// Home Assistant restart still triggers a republish.
func (b *Bridge) onConnect() {
	b.logger.Info("MQTT connected")

	if err := b.PublishAvailability(AvailabilityOnline); err != nil {
		b.logger.Warn("Failed to re-assert online status", "error", err)
	}

	b.subscribeHomeAssistantStatus()
	b.refresh()
}

// onConnectionLost logs unexpected broker disconnects. Automatic reconnect
// handles recovery, and onConnect re-asserts availability.
func (b *Bridge) onConnectionLost(err error) {
	b.logger.Warn("MQTT connection lost", "error", err)
}

// onHomeAssistantStatus refreshes discovery when Home Assistant announces
// itself online. Its will message ("offline") must not trigger a republish.
func (b *Bridge) onHomeAssistantStatus(_ string, payload []byte) {
	status := strings.TrimSpace(string(payload))
	b.logger.Debug("Home Assistant status received", "payload", status)

	if !strings.EqualFold(status, AvailabilityOnline) {
		return
	}

	b.refresh()
}

// refresh invokes the discovery callback when one is installed. The callback
// is copied under the lock and invoked outside it so a slow refresh cannot
// block SetRefreshDiscovery, while refreshMux serializes invocations: the
// callback may be triggered by onConnect and by Home Assistant's birth message
// at the same time, and must never run concurrently with itself.
func (b *Bridge) refresh() {
	b.refreshDiscoveryMux.RLock()
	refresh := b.refreshDiscovery
	b.refreshDiscoveryMux.RUnlock()

	if refresh == nil {
		return
	}

	b.refreshMux.Lock()
	defer b.refreshMux.Unlock()

	refresh()
}
