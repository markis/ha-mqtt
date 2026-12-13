// Package discovery builds the Home Assistant MQTT discovery payloads and
// topics that announce a device and its entities.
//
// Callers own the device-specific entity tables: an application defines its
// sensors and binary sensors as Entity values and hands them to a Builder,
// which turns them into the Component map Home Assistant expects.
package discovery

import (
	"maps"
	"strings"
)

// Home Assistant platform names used in discovery components.
const (
	PlatformSensor       = "sensor"
	PlatformBinarySensor = "binary_sensor"
)

// Home Assistant state class names used in discovery components.
const (
	StateClassMeasurement     = "measurement"
	StateClassTotal           = "total"
	StateClassTotalIncreasing = "total_increasing"
)

// Home Assistant device class names used in discovery components.
const (
	DeviceClassBattery   = "battery"
	DeviceClassCurrent   = "current"
	DeviceClassEnergy    = "energy"
	DeviceClassGas       = "gas"
	DeviceClassPower     = "power"
	DeviceClassTimestamp = "timestamp"
	DeviceClassVoltage   = "voltage"
	DeviceClassWater     = "water"
)

// DefaultQoS is the QoS used for retained discovery and state messages.
const DefaultQoS = 1

// Payload is a Home Assistant MQTT discovery message, published retained to a
// device's discovery config topic.
type Payload struct {
	Device            DeviceInfo           `json:"device"`
	Origin            OriginInfo           `json:"origin"`
	Components        map[string]Component `json:"components"`
	StateTopic        string               `json:"state_topic"`
	AvailabilityTopic string               `json:"availability_topic"`
	QoS               int                  `json:"qos"`
}

// DeviceInfo represents the device information in HA discovery.
type DeviceInfo struct {
	Identifiers  string `json:"identifiers"`
	Name         string `json:"name"`
	Manufacturer string `json:"manufacturer,omitempty"`
	Model        string `json:"model,omitempty"`
	SWVersion    string `json:"sw_version,omitempty"`
	SerialNumber string `json:"serial_number,omitempty"`
	HWVersion    string `json:"hw_version,omitempty"`
}

// OriginInfo represents the origin information in HA discovery.
type OriginInfo struct {
	Name       string `json:"name"`
	SWVersion  string `json:"sw_version,omitempty"`
	SupportURL string `json:"support_url,omitempty"`
}

// Component represents a single entity of a Home Assistant device.
type Component struct {
	Platform            string `json:"platform"`
	Name                string `json:"name,omitempty"`
	ValueTemplate       string `json:"value_template"`
	UniqueID            string `json:"unique_id"`
	JSONAttributesTopic string `json:"json_attributes_topic,omitempty"`
	DeviceClass         string `json:"device_class,omitempty"`
	StateClass          string `json:"state_class,omitempty"`
	UnitOfMeasurement   string `json:"unit_of_measurement,omitempty"`
	Icon                string `json:"icon,omitempty"`
	ExpireAfter         int    `json:"expire_after,omitempty"`
	ForceUpdate         bool   `json:"force_update,omitempty"`
	// SuggestedDisplayPrecision suggests the number of decimals Home
	// Assistant renders for numeric states.
	SuggestedDisplayPrecision int `json:"suggested_display_precision,omitempty"`
}

// Entity describes one Home Assistant entity exposed for a device.
type Entity struct {
	// ObjectID is the state payload field the value template reads, and the
	// suffix of the entity's unique ID and component key.
	ObjectID string
	// Name is the entity's display name.
	Name string
	// Platform is PlatformSensor or PlatformBinarySensor.
	Platform string
	// DeviceClass, StateClass, Unit and Icon are optional entity metadata.
	DeviceClass string
	StateClass  string
	Unit        string
	Icon        string
	// DisplayPrecision suggests the number of rendered decimals.
	DisplayPrecision int
}

// StatePayload is the message published to a device state topic.
//
// Entity values are flattened to the top level because Home Assistant's
// template engine resolves attribute-style lookups against Python dict
// methods first: nesting values under a key named "values" silently resolves
// to the builtin dict.values() method and renders every entity unknown.
type StatePayload struct {
	// Values holds the entity values; TopLevel flattens them into the
	// payload root for publishing.
	Values map[string]any
	// LastSeen is the ISO 8601 timestamp of the update.
	LastSeen string
}

// TopLevel returns the payload with entity values flattened to the root,
// alongside the last-seen timestamp.
func (s StatePayload) TopLevel() map[string]any {
	payload := make(map[string]any, len(s.Values)+1)
	maps.Copy(payload, s.Values)
	payload["lastseen"] = s.LastSeen
	return payload
}

// NormalizeID converts a device address into a topic-safe identifier: it is
// lowercased and every character outside [a-z0-9_-] is replaced by "_", so
// "AA:BB:CC:DD:EE:FF" becomes "aa_bb_cc_dd_ee_ff". The output is safe as an
// MQTT topic level and as a Home Assistant object ID, and passing it again is
// idempotent.
//
// An empty input stays empty; callers are responsible for rejecting a device
// without an identifier.
func NormalizeID(address string) string {
	var builder strings.Builder
	builder.Grow(len(address))

	for _, char := range strings.ToLower(address) {
		switch {
		case char >= 'a' && char <= 'z', char >= '0' && char <= '9', char == '_', char == '-':
			builder.WriteRune(char)
		default:
			builder.WriteByte('_')
		}
	}

	return builder.String()
}

// ComponentKey returns the components map key, and unique ID prefix, for an
// object of a device. Both IDs are normalized the same way as the topic
// helpers, so the key is valid as a Home Assistant object ID.
func ComponentKey(deviceID, objectID string) string {
	return NormalizeID(deviceID) + "_" + NormalizeID(objectID)
}

// ValueTemplate returns the state topic template that reads a field from the
// flattened state payload.
//
// The object ID is read with subscript syntax rather than attribute access:
// Jinja resolves attribute lookups against Python dict methods first, so
// "{{ value_json.items }}" renders the bound method instead of the value, and
// "{{ value_json.pm2-5 }}" parses as "value_json.pm2 - 5". A subscript reads
// the key for both.
func ValueTemplate(objectID string) string {
	escaped := strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(objectID)
	return "{{ value_json['" + escaped + "'] }}"
}

// ConfigTopic generates the MQTT topic for Home Assistant discovery.
func ConfigTopic(haDiscoveryTopic, deviceID string) string {
	return haDiscoveryTopic + "/device/" + NormalizeID(deviceID) + "/config"
}

// StateTopic generates the MQTT topic for device state.
func StateTopic(baseTopic, deviceID string) string {
	return baseTopic + "/" + NormalizeID(deviceID) + "/state"
}

// AttributesTopic generates the MQTT topic for device attributes.
func AttributesTopic(baseTopic, deviceID string) string {
	return baseTopic + "/" + NormalizeID(deviceID) + "/attributes"
}

// StatusTopic generates the MQTT topic for online/offline availability.
func StatusTopic(baseTopic string) string {
	return baseTopic + "/status"
}

// Builder assembles a discovery payload for one device.
type Builder struct {
	deviceID string
	payload  Payload
}

// NewBuilder returns a Builder for the device identified by deviceID. The ID
// is normalized the same way as the topic helpers, so callers may pass a raw
// device address.
func NewBuilder(deviceID string) *Builder {
	return &Builder{
		deviceID: NormalizeID(deviceID),
		payload:  Payload{QoS: DefaultQoS, Components: make(map[string]Component)},
	}
}

// WithDevice sets the Home Assistant device block.
func (b *Builder) WithDevice(device DeviceInfo) *Builder {
	b.payload.Device = device
	return b
}

// WithOrigin sets the Home Assistant origin block.
func (b *Builder) WithOrigin(origin OriginInfo) *Builder {
	b.payload.Origin = origin
	return b
}

// WithTopics sets the state and availability topics derived from baseTopic.
func (b *Builder) WithTopics(baseTopic string) *Builder {
	b.payload.StateTopic = StateTopic(baseTopic, b.deviceID)
	b.payload.AvailabilityTopic = StatusTopic(baseTopic)
	return b
}

// WithQoS overrides the QoS advertised to Home Assistant.
func (b *Builder) WithQoS(qos int) *Builder {
	b.payload.QoS = qos
	return b
}

// AddEntities adds one component per entity. The optional override runs on
// each component before it is stored, so callers can apply per-device
// settings such as expire_after, force_update or an icon; it may be nil.
func (b *Builder) AddEntities(entities []Entity, override func(objectID string, component *Component)) *Builder {
	for _, entity := range entities {
		component := Component{
			Platform:                  entity.Platform,
			Name:                      entity.Name,
			ValueTemplate:             ValueTemplate(entity.ObjectID),
			UniqueID:                  ComponentKey(b.deviceID, entity.ObjectID),
			DeviceClass:               entity.DeviceClass,
			StateClass:                entity.StateClass,
			UnitOfMeasurement:         entity.Unit,
			Icon:                      entity.Icon,
			SuggestedDisplayPrecision: entity.DisplayPrecision,
		}
		if override != nil {
			override(entity.ObjectID, &component)
		}
		b.payload.Components[ComponentKey(b.deviceID, entity.ObjectID)] = component
	}

	return b
}

// AddComponent stores a component under the key for objectID.
func (b *Builder) AddComponent(objectID string, component Component) *Builder {
	b.payload.Components[ComponentKey(b.deviceID, objectID)] = component
	return b
}

// AddLastSeen adds the timestamp sensor sourced from the top-level lastseen
// field of the state payload.
func (b *Builder) AddLastSeen() *Builder {
	return b.AddComponent("lastseen", Component{
		Platform:      PlatformSensor,
		Name:          "Last Seen",
		DeviceClass:   DeviceClassTimestamp,
		ValueTemplate: ValueTemplate("lastseen"),
		UniqueID:      ComponentKey(b.deviceID, "lastseen"),
	})
}

// WithAttributesTopic attaches the attributes topic, derived from baseTopic,
// to the component for objectID. It is a no-op when that component is not
// present, so callers may pick an entity that depends on the device type.
func (b *Builder) WithAttributesTopic(baseTopic, objectID string) *Builder {
	key := ComponentKey(b.deviceID, objectID)
	component, ok := b.payload.Components[key]
	if !ok {
		return b
	}
	component.JSONAttributesTopic = AttributesTopic(baseTopic, b.deviceID)
	b.payload.Components[key] = component
	return b
}

// Build returns the assembled payload.
func (b *Builder) Build() Payload {
	if b.payload.Components == nil {
		b.payload.Components = make(map[string]Component)
	}
	return b.payload
}
