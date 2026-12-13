package mqtt

import (
	"bufio"
	"errors"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
)

const (
	integrationConnectTimeout = 2 * time.Second
	integrationRequestTimeout = 2 * time.Second
	integrationWait           = 5 * time.Second

	integrationBaseTopic = "integration"
)

// errMalformedPacket is returned by the silent broker when a client sends a
// packet it cannot parse.
var errMalformedPacket = errors.New("malformed MQTT packet")

// startBroker starts an in-process mochi-mqtt broker on address and returns the
// address it bound to. Passing "127.0.0.1:0" lets the OS choose a free port.
func startBroker(t *testing.T, address string) string {
	t.Helper()

	server := mochi.New(&mochi.Options{Logger: slog.New(slog.DiscardHandler)})
	if err := server.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatalf("failed to add broker auth hook: %v", err)
	}

	tcp := listeners.NewTCP(listeners.Config{ID: "tcp", Address: address})
	if err := server.AddListener(tcp); err != nil {
		t.Fatalf("failed to add broker listener: %v", err)
	}

	go func() {
		// Serve returns after Close; the error is the listener being closed.
		_ = server.Serve()
	}()

	t.Cleanup(func() { _ = server.Close() })

	return tcp.Address()
}

// splitBrokerAddress splits a host:port listener address.
func splitBrokerAddress(t *testing.T, address string) (string, int) {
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

// connectClient builds and connects a client to the broker at address.
func connectClient(t *testing.T, address string, options func(*ClientConfig)) *PahoClient {
	t.Helper()

	host, port := splitBrokerAddress(t, address)
	config := ClientConfig{
		Host:                 host,
		Port:                 port,
		ClientID:             t.Name(),
		ConnectTimeout:       integrationConnectTimeout,
		RequestTimeout:       integrationRequestTimeout,
		MaxReconnectInterval: 100 * time.Millisecond,
	}
	if options != nil {
		options(&config)
	}

	client, err := NewClient(&config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}

	if connectErr := client.Connect(); connectErr != nil {
		t.Fatalf("Connect() failed: %v", connectErr)
	}

	t.Cleanup(client.Disconnect)

	return client
}

// waitForMessage reads one payload from the channel or fails the test.
func waitForMessage(t *testing.T, messages <-chan string) string {
	t.Helper()

	select {
	case message := <-messages:
		return message
	case <-time.After(integrationWait):
		t.Fatal("timed out waiting for a message")
		return ""
	}
}

func TestIntegrationWildcardDispatch(t *testing.T) {
	address := startBroker(t, "127.0.0.1:0")

	subscriber := connectClient(t, address, nil)
	messages := make(chan string, 1)

	if err := subscriber.Subscribe(integrationBaseTopic+"/+/command", 1, func(topic string, payload []byte) {
		messages <- topic + "=" + string(payload)
	}); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	publisher := connectClient(t, address, func(config *ClientConfig) {
		config.ClientID += "-publisher"
	})

	if err := publisher.Publish(integrationBaseTopic+"/lamp/command", "on", 1, false); err != nil {
		t.Fatalf("Publish() failed: %v", err)
	}

	if got, want := waitForMessage(t, messages), integrationBaseTopic+"/lamp/command=on"; got != want {
		t.Errorf("handler received %q, want %q", got, want)
	}
}

func TestIntegrationPublishFromHandler(t *testing.T) {
	// Ordered delivery would run this handler on Paho's router goroutine, so
	// the publish would wait for a PUBACK the router cannot process.
	address := startBroker(t, "127.0.0.1:0")

	subscriber := connectClient(t, address, nil)
	results := make(chan string, 1)

	if err := subscriber.Subscribe(integrationBaseTopic+"/result", 1, func(_ string, payload []byte) {
		results <- string(payload)
	}); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	publisher := connectClient(t, address, func(config *ClientConfig) {
		config.ClientID += "-handler"
	})

	if err := publisher.Subscribe(integrationBaseTopic+"/command", 1, func(_ string, _ []byte) {
		publishErr := publisher.Publish(integrationBaseTopic+"/result", "done", 1, false)
		if publishErr != nil {
			t.Errorf("Publish() from a handler failed: %v", publishErr)
		}
	}); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	if err := subscriber.Publish(integrationBaseTopic+"/command", "run", 1, false); err != nil {
		t.Fatalf("Publish() failed: %v", err)
	}

	if got := waitForMessage(t, results); got != "done" {
		t.Errorf("handler publish delivered %q, want done", got)
	}
}

func TestIntegrationLastWillOnAbruptDisconnect(t *testing.T) {
	brokerAddress := startBroker(t, "127.0.0.1:0")
	proxyAddress, cut := startTCPProxy(t, brokerAddress)

	observer := connectClient(t, brokerAddress, func(config *ClientConfig) {
		config.ClientID += "-observer"
	})

	wills := make(chan string, 1)
	if err := observer.Subscribe(integrationBaseTopic+"/will", 1, func(_ string, payload []byte) {
		wills <- string(payload)
	}); err != nil {
		t.Fatalf("Subscribe() failed: %v", err)
	}

	connectClient(t, proxyAddress, func(config *ClientConfig) {
		config.ClientID += "-will"
		config.WillTopic = integrationBaseTopic + "/will"
		config.WillPayload = "offline"
		config.WillQoS = 1
		config.WillRetain = true
	})

	// Dropping the TCP connection without a DISCONNECT is what makes the broker
	// publish the retained last will.
	cut()

	if got := waitForMessage(t, wills); got != "offline" {
		t.Errorf("last will payload = %q, want offline", got)
	}
}

func TestIntegrationPublishTimesOut(t *testing.T) {
	// A broker that completes the handshake but never acknowledges a publish.
	address := startSilentBroker(t)

	host, port := splitBrokerAddress(t, address)
	client, err := NewClient(&ClientConfig{
		Host:           host,
		Port:           port,
		ClientID:       "timeout",
		ConnectTimeout: integrationConnectTimeout,
		RequestTimeout: 100 * time.Millisecond,
		KeepAlive:      time.Minute,
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewClient() failed: %v", err)
	}
	t.Cleanup(client.Disconnect)

	if connectErr := client.Connect(); connectErr != nil {
		t.Fatalf("Connect() failed: %v", connectErr)
	}

	start := time.Now()

	err = client.Publish(integrationBaseTopic+"/state", "value", 1, false)
	if !errors.Is(err, ErrBrokerTimeout) {
		t.Fatalf("Publish() error = %v, want %v", err, ErrBrokerTimeout)
	}
	if elapsed := time.Since(start); elapsed > integrationWait {
		t.Errorf("Publish() waited %v, want about the request timeout", elapsed)
	}
}

// startSilentBroker accepts MQTT connections, acknowledges the CONNECT and then
// never answers another packet, so a QoS 1 publish can only time out.
func startSilentBroker(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serveSilent(conn)
		}
	}()

	return listener.Addr().String()
}

// serveSilent completes the MQTT handshake and then drains the connection.
func serveSilent(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	header, err := reader.ReadByte()
	if err != nil || header != 0x10 {
		return
	}
	length, err := readRemainingLength(reader)
	if err != nil {
		return
	}
	if _, err := io.CopyN(io.Discard, reader, int64(length)); err != nil {
		return
	}

	// CONNACK: session present, connection accepted.
	if _, err := conn.Write([]byte{0x20, 0x02, 0x00, 0x00}); err != nil {
		return
	}

	_, _ = io.Copy(io.Discard, reader)
}

// readRemainingLength decodes an MQTT variable-length integer.
func readRemainingLength(reader *bufio.Reader) (int, error) {
	multiplier := 1
	value := 0

	for {
		encoded, err := reader.ReadByte()
		if err != nil {
			return 0, err
		}

		value += int(encoded&127) * multiplier
		if encoded&128 == 0 {
			return value, nil
		}

		multiplier *= 128
		if multiplier > 128*128*128 {
			return 0, errMalformedPacket
		}
	}
}

// startTCPProxy forwards connections to target and returns its address plus a
// function that drops every forwarded connection.
func startTCPProxy(t *testing.T, target string) (string, func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	var (
		mux     sync.Mutex
		conns   []net.Conn
		closed  bool
		cutOnce sync.Once
		cutFunc func()
	)

	cutFunc = func() {
		cutOnce.Do(func() {
			mux.Lock()
			closed = true
			for _, conn := range conns {
				_ = conn.Close()
			}
			conns = nil
			mux.Unlock()

			_ = listener.Close()
		})
	}
	t.Cleanup(cutFunc)

	go func() {
		for {
			clientConn, err := listener.Accept()
			if err != nil {
				return
			}

			upstreamConn, err := net.Dial("tcp", target)
			if err != nil {
				_ = clientConn.Close()
				continue
			}

			mux.Lock()
			if closed {
				mux.Unlock()
				_ = clientConn.Close()
				_ = upstreamConn.Close()

				return
			}
			conns = append(conns, clientConn, upstreamConn)
			mux.Unlock()

			go func() {
				_, _ = io.Copy(upstreamConn, clientConn)
				_ = upstreamConn.Close()
			}()
			go func() {
				_, _ = io.Copy(clientConn, upstreamConn)
				_ = clientConn.Close()
			}()
		}
	}()

	return listener.Addr().String(), cutFunc
}
