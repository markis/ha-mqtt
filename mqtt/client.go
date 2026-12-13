// Package mqtt is a bounded, context-free MQTT transport built on the Paho
// client. It knows nothing about Home Assistant: discovery payloads live in
// the discovery package and the publishing workflow lives in the bridge
// package.
package mqtt

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// DefaultRequestTimeout is the default bound on Publish, Subscribe, and Unsubscribe waits.
const DefaultRequestTimeout = 10 * time.Second

// Default ports for plaintext and TLS MQTT brokers.
const (
	DefaultPort    = 1883
	DefaultTLSPort = 8883

	// DefaultMaxReconnectInterval caps the exponential backoff between
	// reconnect attempts. Paho's own default is ten minutes, which leaves
	// every entity unavailable for minutes after the broker returns.
	DefaultMaxReconnectInterval = 30 * time.Second
	// DefaultConnectRetryInterval is the delay between attempts when
	// ClientConfig.ConnectRetry is enabled.
	DefaultConnectRetryInterval = 5 * time.Second
	// DefaultConnectRetryTimeout bounds a retrying connect attempt. Paho keeps
	// retrying in the background until the connection succeeds or the client
	// disconnects, so without a bound an unreachable broker would block
	// Connect forever.
	DefaultConnectRetryTimeout = 5 * time.Minute
)

var (
	// ErrNilConfig is returned when NewClient is called without a config.
	ErrNilConfig = errors.New("mqtt client config must not be nil")
	// ErrHostRequired is returned when the broker host is empty.
	ErrHostRequired = errors.New("mqtt broker host must be specified")
	// ErrInvalidPort is returned when the broker port is outside 1-65535.
	ErrInvalidPort = errors.New("mqtt broker port out of range")
	// ErrIncompleteTLSKeyPair is returned when only one of the client
	// certificate and key is configured, which would silently degrade mutual
	// TLS to server-only TLS.
	ErrIncompleteTLSKeyPair = errors.New("mqtt client certificate and key must both be set")
	// ErrInvalidQoS is returned when a publish or subscribe QoS is not 0, 1 or
	// 2. Paho does not validate the level, so an invalid value would become an
	// MQTT protocol violation on the wire.
	ErrInvalidQoS = errors.New("invalid MQTT QoS")
)

var (
	// ErrParseCACertificate is returned when the configured CA certificate
	// file does not contain any PEM-encoded certificate.
	ErrParseCACertificate = errors.New("failed to parse CA certificate")
	// ErrConnectTimeout is returned when the broker does not complete the
	// connection handshake within the configured ConnectTimeout.
	ErrConnectTimeout = errors.New("failed to connect to MQTT broker: timed out")
	// ErrBrokerTimeout is returned when the broker does not acknowledge a
	// publish, subscribe or unsubscribe within the configured RequestTimeout.
	// A timed-out publish has an unknown outcome: Paho keeps the message in
	// its store, so it may still be delivered after a reconnect.
	ErrBrokerTimeout = errors.New("timed out waiting for the MQTT broker")
	// ErrNotConnected is returned by Publish when the client is not connected.
	// It fails fast instead of letting Paho queue the message and block the
	// caller for RequestTimeout.
	ErrNotConnected = errors.New("not connected to the MQTT broker")
)

// PahoClient wraps the Paho MQTT client.
type PahoClient struct {
	client mqtt.Client
	config ClientConfig
	logger *slog.Logger

	// Callback handlers. Paho invokes them from its own goroutines, so both
	// reads and writes take handlersMux.
	onConnect        ConnectHandler
	onConnectionLost ConnectionLostHandler
	handlersMux      sync.RWMutex

	// subscriptions records the filters whose SUBSCRIBE the broker has
	// acknowledged. Dispatch checks it to drop messages that a stale Paho
	// callback delivers after a successful UNSUBSCRIBE; the handler itself is
	// captured by the callback, so no per-message lookup is needed.
	subscriptions    map[string]struct{}
	subscriptionsMux sync.RWMutex
}

// NewClient creates a new MQTT client. The config is copied before defaults
// are applied, so the caller's struct is never mutated.
func NewClient(config *ClientConfig, logger *slog.Logger) (*PahoClient, error) {
	cfg, err := normalizeConfig(config)
	if err != nil {
		return nil, err
	}

	if logger == nil {
		logger = slog.Default()
	}

	client := &PahoClient{
		config:        cfg,
		logger:        logger,
		subscriptions: make(map[string]struct{}),
	}

	// Configure TLS if enabled
	var tlsConfig *tls.Config
	if cfg.TLSEnabled {
		var err error
		tlsConfig, err = client.configureTLS()
		if err != nil {
			return nil, fmt.Errorf("failed to configure TLS: %w", err)
		}
	}

	// Create MQTT client options. Register exactly one broker URL: paho tries
	// brokers in the order they are added, so a plaintext URL registered ahead
	// of the TLS URL would make an encrypted connection start in the clear.
	opts := mqtt.NewClientOptions()
	opts.AddBroker(brokerURL(&cfg))
	opts.SetClientID(cfg.ClientID)

	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
		opts.SetPassword(cfg.Password)
	}

	opts.SetKeepAlive(cfg.KeepAlive)
	opts.SetConnectTimeout(cfg.ConnectTimeout)
	opts.SetAutoReconnect(true)
	opts.SetMaxReconnectInterval(cfg.MaxReconnectInterval)
	opts.SetConnectRetry(cfg.ConnectRetry)
	opts.SetConnectRetryInterval(cfg.ConnectRetryInterval)
	// Handlers are allowed to publish, which blocks on the broker
	// acknowledgement. With ordered delivery Paho runs them on its router
	// goroutine, so a publish from a handler stalls every other inbound
	// message (and its own PUBACK) until RequestTimeout. Disable ordering so
	// each message is dispatched on its own goroutine; MessageHandler is
	// documented as concurrent for that reason.
	opts.SetOrderMatters(false)
	opts.SetDefaultPublishHandler(client.defaultMessageHandler)

	if tlsConfig != nil {
		opts.SetTLSConfig(tlsConfig)
	}

	// Set Last Will and Testament
	if cfg.WillTopic != "" {
		opts.SetWill(cfg.WillTopic, cfg.WillPayload, cfg.WillQoS, cfg.WillRetain)
	}

	// Set connection handlers
	opts.SetOnConnectHandler(client.onConnectHandler)
	opts.SetConnectionLostHandler(client.onConnectionLostHandler)

	client.client = mqtt.NewClient(opts)
	return client, nil
}

// normalizeConfig copies config, fills its defaults and validates it, so
// NewClient never mutates the caller's struct.
func normalizeConfig(config *ClientConfig) (ClientConfig, error) {
	if config == nil {
		return ClientConfig{}, ErrNilConfig
	}

	cfg := *config

	if cfg.KeepAlive == 0 {
		cfg.KeepAlive = 60 * time.Second
	}
	if cfg.ConnectTimeout == 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	if cfg.MaxReconnectInterval == 0 {
		cfg.MaxReconnectInterval = DefaultMaxReconnectInterval
	}
	if cfg.ConnectRetryInterval == 0 {
		cfg.ConnectRetryInterval = DefaultConnectRetryInterval
	}
	if cfg.ConnectRetryTimeout == 0 {
		cfg.ConnectRetryTimeout = DefaultConnectRetryTimeout
	}
	if cfg.Port == 0 {
		cfg.Port = DefaultPort
		if cfg.TLSEnabled {
			cfg.Port = DefaultTLSPort
		}
	}

	if cfg.Host == "" {
		return ClientConfig{}, ErrHostRequired
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return ClientConfig{}, fmt.Errorf("%w: %d", ErrInvalidPort, cfg.Port)
	}
	if (cfg.TLSCert == "") != (cfg.TLSKey == "") {
		return ClientConfig{}, ErrIncompleteTLSKeyPair
	}

	return cfg, nil
}

// brokerURL returns the broker address with the scheme that matches the
// transport security: "ssl" when TLS is enabled, "tcp" otherwise.
func brokerURL(config *ClientConfig) string {
	scheme := "tcp"
	if config.TLSEnabled {
		scheme = "ssl"
	}

	return scheme + "://" + net.JoinHostPort(config.Host, strconv.Itoa(config.Port))
}

// waitForBroker blocks until a broker operation token completes. Paho tokens
// carry no deadline of their own, so a lost acknowledgement would otherwise
// block the caller forever.
func waitForBroker(token mqtt.Token, timeout time.Duration) error {
	if !token.WaitTimeout(timeout) {
		return fmt.Errorf("%w after %s", ErrBrokerTimeout, timeout)
	}
	if err := token.Error(); err != nil {
		return err //nolint:wrapcheck // callers add the operation and topic
	}

	return nil
}

// Connect establishes connection to the MQTT broker.
//
// With ConnectRetry enabled the wait is bounded by ConnectRetryTimeout instead
// of ConnectTimeout: Paho retries in the background and only completes the
// token once a connection succeeds, so timing out at ConnectTimeout would
// abort the retry loop before it could do what the option promises.
func (c *PahoClient) Connect() error {
	c.logger.Info("Connecting to MQTT broker", "host", c.config.Host, "port", c.config.Port)

	timeout := c.config.ConnectTimeout
	if c.config.ConnectRetry {
		timeout = c.config.ConnectRetryTimeout
	}

	token := c.client.Connect()
	if !token.WaitTimeout(timeout) {
		// Abandon the attempt. Without this paho keeps connecting in the
		// background and may later fire onConnect on a client the caller
		// believes failed.
		c.client.Disconnect(0)
		return fmt.Errorf("%w after %s", ErrConnectTimeout, timeout)
	}
	if token.Error() != nil {
		return fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
	}

	c.logger.Info("Connected to MQTT broker")
	return nil
}

// Disconnect closes the connection to the MQTT broker.
func (c *PahoClient) Disconnect() {
	c.logger.Info("Disconnecting from MQTT broker")
	c.client.Disconnect(1000) // 1 second timeout
}

// IsConnected returns true if the client is connected.
func (c *PahoClient) IsConnected() bool {
	return c.client.IsConnected()
}

// Publish publishes a message to the specified topic.
//
// It returns ErrNotConnected immediately when the broker is unreachable,
// instead of letting Paho store the message and block the caller for
// RequestTimeout. A publish that does time out returns ErrBrokerTimeout, which
// means the outcome is unknown rather than "not delivered".
//
// A nil payload is JSON-encoded as "null". To clear a retained message, pass an
// empty []byte; bridge.RemoveDiscovery and bridge.RemoveState do that for the
// device topics.
func (c *PahoClient) Publish(topic string, payload any, qos byte, retain bool) error {
	if qos > 2 {
		return fmt.Errorf("failed to publish to topic %s: %w", topic, ErrInvalidQoS)
	}

	if !c.client.IsConnected() {
		return fmt.Errorf("failed to publish to topic %s: %w", topic, ErrNotConnected)
	}

	var payloadBytes []byte
	var err error

	switch v := payload.(type) {
	case string:
		payloadBytes = []byte(v)
	case []byte:
		payloadBytes = v
	default:
		// Assume it's a struct that needs JSON encoding
		payloadBytes, err = json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("failed to marshal payload: %w", err)
		}
	}

	c.logger.Debug("Publishing MQTT message", "topic", topic, "qos", qos, "retain", retain)

	token := c.client.Publish(topic, qos, retain, payloadBytes)
	if err := waitForBroker(token, c.config.RequestTimeout); err != nil {
		return fmt.Errorf("failed to publish to topic %s: %w", topic, err)
	}

	return nil
}

// Subscribe subscribes to a topic filter with a message handler.
//
// The filter is marked active before the SUBSCRIBE is sent, so a retained
// message the broker delivers immediately after the SUBACK is not dropped,
// and rolled back when the call fails.
func (c *PahoClient) Subscribe(topic string, qos byte, handler MessageHandler) error {
	if qos > 2 {
		return fmt.Errorf("failed to subscribe to topic %s: %w", topic, ErrInvalidQoS)
	}

	c.logger.Debug("Subscribing to MQTT topic", "topic", topic, "qos", qos)

	// Paho routes each message to the callback registered for the filter that
	// matched it, so dispatch must key on the filter: msg.Topic() is the
	// concrete published topic and never equals a wildcard filter. The
	// callback captures the handler instead of looking it up per message.
	existed := c.activate(topic)

	token := c.client.Subscribe(topic, qos, func(_ mqtt.Client, msg mqtt.Message) {
		c.dispatch(topic, handler, msg)
	})

	if err := waitForBroker(token, c.config.RequestTimeout); err != nil {
		if !existed {
			// A failed subscribe must not leave the filter active; a
			// still-valid earlier subscription keeps it active instead.
			c.deactivate(topic)
		}
		return fmt.Errorf("failed to subscribe to topic %s: %w", topic, err)
	}

	return nil
}

// Unsubscribe unsubscribes from a topic.
//
// The filter stays active until the broker confirms the UNSUBSCRIBE, so a
// failed call keeps delivering messages instead of silently dropping them.
func (c *PahoClient) Unsubscribe(topic string) error {
	c.logger.Debug("Unsubscribing from MQTT topic", "topic", topic)

	token := c.client.Unsubscribe(topic)
	if err := waitForBroker(token, c.config.RequestTimeout); err != nil {
		return fmt.Errorf("failed to unsubscribe from topic %s: %w", topic, err)
	}

	c.deactivate(topic)

	return nil
}

// activate marks filter as subscribed and reports whether it already was.
func (c *PahoClient) activate(filter string) bool {
	c.subscriptionsMux.Lock()
	defer c.subscriptionsMux.Unlock()

	_, existed := c.subscriptions[filter]
	c.subscriptions[filter] = struct{}{}

	return existed
}

// deactivate marks filter as no longer subscribed.
func (c *PahoClient) deactivate(filter string) {
	c.subscriptionsMux.Lock()
	delete(c.subscriptions, filter)
	c.subscriptionsMux.Unlock()
}

// SetOnConnectHandler sets the handler for connect events.
func (c *PahoClient) SetOnConnectHandler(handler ConnectHandler) {
	c.handlersMux.Lock()
	c.onConnect = handler
	c.handlersMux.Unlock()
}

// SetOnConnectionLostHandler sets the handler for connection lost events.
func (c *PahoClient) SetOnConnectionLostHandler(handler ConnectionLostHandler) {
	c.handlersMux.Lock()
	c.onConnectionLost = handler
	c.handlersMux.Unlock()
}

// configureTLS configures TLS settings.
func (c *PahoClient) configureTLS() (*tls.Config, error) {
	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}

	if c.config.TLSInsecure {
		tlsConfig.InsecureSkipVerify = true //nolint:gosec // G402: user-configured insecure TLS
	}

	// Load CA certificate
	if c.config.TLSCA != "" {
		caCert, err := os.ReadFile(c.config.TLSCA)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA certificate: %w", err)
		}
		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, ErrParseCACertificate
		}
		tlsConfig.RootCAs = caCertPool
	}

	// Load client certificate
	if c.config.TLSCert != "" && c.config.TLSKey != "" {
		cert, err := tls.LoadX509KeyPair(c.config.TLSCert, c.config.TLSKey)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	return tlsConfig, nil
}

// onConnectHandler handles connection events. The handler is copied under the
// lock and invoked outside it, so a slow callback cannot block the setters.
func (c *PahoClient) onConnectHandler(_ mqtt.Client) {
	c.logger.Info("MQTT client connected")

	c.handlersMux.RLock()
	handler := c.onConnect
	c.handlersMux.RUnlock()

	if handler != nil {
		handler()
	}
}

// onConnectionLostHandler handles connection lost events.
func (c *PahoClient) onConnectionLostHandler(_ mqtt.Client, err error) {
	c.logger.Warn("MQTT connection lost", "error", err)

	c.handlersMux.RLock()
	handler := c.onConnectionLost
	c.handlersMux.RUnlock()

	if handler != nil {
		handler(err)
	}
}

// dispatch invokes handler when filter is still subscribed. The handler
// receives the concrete topic msg was published to, which differs from the
// filter for wildcard subscriptions.
func (c *PahoClient) dispatch(filter string, handler MessageHandler, msg mqtt.Message) {
	c.subscriptionsMux.RLock()
	_, active := c.subscriptions[filter]
	c.subscriptionsMux.RUnlock()

	if active && handler != nil {
		handler(msg.Topic(), msg.Payload())
	}
}

// defaultMessageHandler handles messages for topics without specific handlers.
func (c *PahoClient) defaultMessageHandler(_ mqtt.Client, msg mqtt.Message) {
	// No subscription route matched, which usually means a topic was published
	// to a wildcard subscription the application did not configure. Log it at
	// warn level so the silent drop is visible; payloads may be sensitive, so
	// only the size is logged.
	c.logger.Warn("Received unhandled MQTT message", "topic", msg.Topic(), "bytes", len(msg.Payload()))
}
