package mqtt

import (
	"time"
)

// MessageHandler represents a callback function for handling incoming MQTT
// messages. The topic is the concrete topic a message was published to, which
// can differ from a wildcard subscription filter.
//
// Paho invokes handlers concurrently, on goroutines of its own, and a handler
// may publish: ordered delivery is disabled precisely so that a publish which
// waits for a broker acknowledgement does not stall the packet router. A
// handler must therefore be safe for concurrent use.
type MessageHandler func(topic string, payload []byte)

// ConnectHandler represents a callback function for handling MQTT connect events.
type ConnectHandler func()

// ConnectionLostHandler represents a callback function for handling MQTT connection lost events.
type ConnectionLostHandler func(error)

// ClientConfig represents MQTT client configuration.
type ClientConfig struct {
	Host string
	// Port defaults to DefaultPort, or DefaultTLSPort when TLSEnabled is set.
	Port     int
	Username string
	Password string
	ClientID string

	TLSEnabled  bool
	TLSInsecure bool
	TLSCA       string
	TLSCert     string
	TLSKey      string

	KeepAlive      time.Duration
	ConnectTimeout time.Duration
	// MaxReconnectInterval caps the backoff between reconnect attempts. Zero
	// means DefaultMaxReconnectInterval.
	MaxReconnectInterval time.Duration
	// ConnectRetry makes Connect retry until the broker answers instead of
	// failing at the first attempt, which matters while a broker is starting.
	// The retry window is bounded by ConnectRetryTimeout, not ConnectTimeout.
	ConnectRetry bool
	// ConnectRetryTimeout bounds the whole retrying connect attempt when
	// ConnectRetry is set. Zero means DefaultConnectRetryTimeout. It has no
	// effect without ConnectRetry.
	ConnectRetryTimeout time.Duration
	// ConnectRetryInterval is the delay between retries. Zero means
	// DefaultConnectRetryInterval.
	ConnectRetryInterval time.Duration

	// RequestTimeout bounds how long Publish, Subscribe, and Unsubscribe wait
	// for broker operations. Without it, QoS 1 publishes pending during a
	// broker outage can block callers indefinitely.
	RequestTimeout time.Duration

	// Last Will and Testament
	WillTopic   string
	WillPayload string
	WillQoS     byte
	WillRetain  bool
}

// Client interface defines the MQTT client operations.
type Client interface {
	Connect() error
	Disconnect()
	IsConnected() bool

	Publish(topic string, payload any, qos byte, retain bool) error
	Subscribe(topic string, qos byte, handler MessageHandler) error
	Unsubscribe(topic string) error

	SetOnConnectHandler(handler ConnectHandler)
	SetOnConnectionLostHandler(handler ConnectionLostHandler)
}
