package mqtt

import (
	"time"
)

// MessageHandler represents a callback function for handling incoming MQTT messages.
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
