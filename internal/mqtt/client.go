package mqtt

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// MessageHandler processes incoming MQTT messages.
type MessageHandler func(topic string, payload []byte)

// Publisher is the minimal MQTT interface required by account managers and tests.
type Publisher interface {
	PublishJSON(topic string, retained bool, v any) error
	Subscribe(topic string, handler MessageHandler) error
	Unsubscribe(topic string) error
	IsConnected() bool
}

// Client wraps paho.mqtt.golang with auto-reconnect, LWT, and subscription tracking.
type Client struct {
	client   paho.Client
	sysTopic string

	mu   sync.RWMutex
	subs map[string]MessageHandler
}

// NewClient connects to the MQTT broker with Last Will & Testament on <sysTopic>/status.
func NewClient(brokerURL, username, password, sysTopic string, onConnect func()) (*Client, error) {
	sysTopic = strings.Trim(sysTopic, "/")
	c := &Client{
		sysTopic: sysTopic,
		subs:     make(map[string]MessageHandler),
	}

	willPayload, _ := json.Marshal(map[string]any{"online": false})

	opts := paho.NewClientOptions().
		AddBroker(brokerURL).
		SetClientID(fmt.Sprintf("twidge-%d", time.Now().UnixNano())).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(3*time.Second).
		SetKeepAlive(30*time.Second).
		SetWill(sysTopic+"/status", string(willPayload), 1, true)

	if username != "" {
		opts.SetUsername(username)
		opts.SetPassword(password)
	}

	opts.SetOnConnectHandler(func(pc paho.Client) {
		c.resubscribeAll()
		_ = c.PublishJSON(sysTopic+"/status", true, map[string]any{"online": true, "mqtt_connected": true})
		if onConnect != nil {
			onConnect()
		}
	})
	opts.SetConnectionLostHandler(func(_ paho.Client, err error) {
		log.Printf("[mqtt] connection lost: %v", err)
	})

	pc := paho.NewClient(opts)
	c.client = pc

	tok := pc.Connect()
	if !tok.WaitTimeout(10 * time.Second) {
		return nil, fmt.Errorf("mqtt connect timeout to %s", brokerURL)
	}
	if err := tok.Error(); err != nil {
		return nil, fmt.Errorf("mqtt connect failed: %w", err)
	}
	return c, nil
}

// IsConnected reports whether the MQTT client is currently connected.
func (c *Client) IsConnected() bool {
	return c.client != nil && c.client.IsConnected()
}

// PublishJSON marshals v to JSON and publishes it with QoS 1.
func (c *Client) PublishJSON(topic string, retained bool, v any) error {
	if c.client == nil {
		return nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tok := c.client.Publish(topic, 1, retained, data)
	if !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt publish timeout on %s", topic)
	}
	return tok.Error()
}

// Subscribe registers a handler for an MQTT topic filter and subscribes immediately if connected.
func (c *Client) Subscribe(topic string, handler MessageHandler) error {
	c.mu.Lock()
	c.subs[topic] = handler
	c.mu.Unlock()

	if c.client == nil || !c.client.IsConnected() {
		return nil
	}
	tok := c.client.Subscribe(topic, 1, func(_ paho.Client, m paho.Message) {
		handler(m.Topic(), m.Payload())
	})
	if !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt subscribe timeout on %s", topic)
	}
	return tok.Error()
}

// Unsubscribe removes a topic filter subscription.
func (c *Client) Unsubscribe(topic string) error {
	c.mu.Lock()
	delete(c.subs, topic)
	c.mu.Unlock()

	if c.client == nil || !c.client.IsConnected() {
		return nil
	}
	tok := c.client.Unsubscribe(topic)
	if !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("mqtt unsubscribe timeout on %s", topic)
	}
	return tok.Error()
}

// Close publishes offline status and disconnects cleanly.
func (c *Client) Close() {
	if c.client != nil && c.client.IsConnected() {
		_ = c.PublishJSON(c.sysTopic+"/status", true, map[string]any{"online": false, "mqtt_connected": false})
		c.client.Disconnect(500)
	}
}

func (c *Client) resubscribeAll() {
	c.mu.RLock()
	snapshot := make(map[string]MessageHandler, len(c.subs))
	for k, v := range c.subs {
		snapshot[k] = v
	}
	c.mu.RUnlock()

	for topic, handler := range snapshot {
		h := handler
		tok := c.client.Subscribe(topic, 1, func(_ paho.Client, m paho.Message) {
			h(m.Topic(), m.Payload())
		})
		tok.WaitTimeout(5 * time.Second)
	}
}
