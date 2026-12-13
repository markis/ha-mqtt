package discovery

import (
	"encoding/json"
	"strings"
	"testing"
)

const (
	testDeviceID   = "AA:BB:CC:DD:EE:FF"
	testLastSeen   = "2024-01-01T12:00:00Z"
	testBaseTopic  = "csi"
	testPrefix     = "homeassistant"
	testOriginName = "testapp"

	normalizedID    = "aa_bb_cc_dd_ee_ff"
	testIdentifier  = "csi_aa_bb_cc_dd_ee_ff"
	testStatusTopic = "csi/status"
	objectIDReading = "reading"
	saltRemaining   = "salt_remaining"
	deviceName      = "Water Softener"
)

func TestNormalizeID(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "mac address", input: "AA:BB:CC:DD:EE:FF", want: normalizedID},
		{name: "already normalized", input: normalizedID, want: normalizedID},
		{name: "numeric meter id", input: "12345678", want: "12345678"},
		{name: "topic-unsafe characters", input: "AA:BB/cc dd+#", want: "aa_bb_cc_dd__"},
		{name: "dots and spaces", input: "Kitchen Sensor 1.2", want: "kitchen_sensor_1_2"},
		{name: "unicode", input: "sensor-Ünit", want: "sensor-_nit"},
		{name: "empty", input: "", want: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := NormalizeID(test.input)
			if got != test.want {
				t.Errorf("NormalizeID(%q) = %q, want %q", test.input, got, test.want)
			}

			// Already-normalized IDs must survive a second pass unchanged;
			// every topic and unique-ID helper normalizes its arguments.
			if again := NormalizeID(got); again != got {
				t.Errorf("NormalizeID(%q) = %q, want idempotent %q", got, again, got)
			}
		})
	}
}

func TestTopics(t *testing.T) {
	tests := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "discovery config",
			got:  ConfigTopic(testPrefix, testDeviceID),
			want: "homeassistant/device/aa_bb_cc_dd_ee_ff/config",
		},
		{
			name: "state",
			got:  StateTopic(testBaseTopic, testDeviceID),
			want: "csi/aa_bb_cc_dd_ee_ff/state",
		},
		{
			name: "state with topic-unsafe device id",
			got:  StateTopic(testBaseTopic, "AA:BB/cc dd+#"),
			want: "csi/aa_bb_cc_dd__/state",
		},
		{
			name: "attributes",
			got:  AttributesTopic(testBaseTopic, testDeviceID),
			want: "csi/aa_bb_cc_dd_ee_ff/attributes",
		},
		{
			name: "status",
			got:  StatusTopic(testBaseTopic),
			want: testStatusTopic,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.got != test.want {
				t.Errorf("topic = %q, want %q", test.got, test.want)
			}
		})
	}
}

func TestComponentKeyAndValueTemplate(t *testing.T) {
	if got, want := ComponentKey(testDeviceID, saltRemaining), "aa_bb_cc_dd_ee_ff_salt_remaining"; got != want {
		t.Errorf("ComponentKey() = %q, want %q", got, want)
	}

	if got, want := ValueTemplate(saltRemaining), "{{ value_json['salt_remaining'] }}"; got != want {
		t.Errorf("ValueTemplate() = %q, want %q", got, want)
	}
}

func TestValueTemplateUsesSubscriptAccess(t *testing.T) {
	// Attribute access breaks for object IDs that collide with a dict method
	// or that are not valid Jinja identifiers. Subscript access reads the key
	// in every case.
	tests := []struct {
		name     string
		objectID string
		want     string
	}{
		{name: "plain identifier", objectID: objectIDReading, want: "{{ value_json['reading'] }}"},
		{name: "dict method items", objectID: "items", want: "{{ value_json['items'] }}"},
		{name: "dict method keys", objectID: "keys", want: "{{ value_json['keys'] }}"},
		{name: "dict method values", objectID: "values", want: "{{ value_json['values'] }}"},
		{name: "dash", objectID: "pm2-5", want: "{{ value_json['pm2-5'] }}"},
		{name: "quote", objectID: `odd'id`, want: `{{ value_json['odd\'id'] }}`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ValueTemplate(test.objectID); got != test.want {
				t.Errorf("ValueTemplate(%q) = %q, want %q", test.objectID, got, test.want)
			}
		})
	}
}

func TestStatePayloadTopLevel(t *testing.T) {
	payload := StatePayload{
		Values: map[string]any{
			saltRemaining: 250,
			"time":        "12:34:56",
		},
		LastSeen: testLastSeen,
	}

	data, err := json.Marshal(payload.TopLevel())
	if err != nil {
		t.Fatalf("Failed to marshal StatePayload: %v", err)
	}

	// Entity values must be flattened to the root: HA templates resolve
	// value_json.values against the builtin dict method, not a key.
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal StatePayload: %v", err)
	}

	if got := decoded[saltRemaining]; got != float64(250) {
		t.Errorf("salt_remaining = %v, want 250", got)
	}
	if got := decoded["time"]; got != "12:34:56" {
		t.Errorf("time = %v, want 12:34:56", got)
	}
	if got := decoded["lastseen"]; got != testLastSeen {
		t.Errorf("lastseen = %v, want %s", got, testLastSeen)
	}
	if _, has := decoded["values"]; has {
		t.Error("State payload must not nest values under a \"values\" key")
	}
}

func TestStatePayloadDoesNotMutateValues(t *testing.T) {
	values := map[string]any{saltRemaining: 250}

	payload := StatePayload{Values: values, LastSeen: testLastSeen}
	payload.TopLevel()

	if _, has := values["lastseen"]; has {
		t.Error("TopLevel() must not write into the caller's values map")
	}
}

// builderEntities is the entity table used by the Builder tests.
func builderEntities() []Entity {
	return []Entity{
		{
			ObjectID: saltRemaining,
			Name:     "Salt Remaining",
			Platform: PlatformSensor,
			Unit:     "lb",
			Icon:     "mdi:shaker",
		},
		{
			ObjectID: "regen_active",
			Name:     "Regenerating",
			Platform: PlatformBinarySensor,
			Icon:     "mdi:autorenew",
		},
	}
}

// overrideEntity applies the per-device settings an application injects.
func overrideEntity(objectID string, component *Component) {
	component.ExpireAfter = 3600
	component.ForceUpdate = true
	if objectID == saltRemaining {
		component.Icon = "mdi:water"
	}
}

// buildTestPayload assembles a payload exercising the Builder end to end.
func buildTestPayload() Payload {
	return NewBuilder(testDeviceID).
		WithDevice(DeviceInfo{Name: deviceName}).
		WithOrigin(OriginInfo{Name: testOriginName}).
		WithTopics(testBaseTopic).
		AddEntities(builderEntities(), overrideEntity).
		AddLastSeen().
		WithAttributesTopic(testBaseTopic, "regen_active").
		Build()
}

func TestBuilderMetadata(t *testing.T) {
	payload := buildTestPayload()

	if payload.QoS != DefaultQoS {
		t.Errorf("QoS = %d, want %d", payload.QoS, DefaultQoS)
	}
	if payload.StateTopic != "csi/aa_bb_cc_dd_ee_ff/state" {
		t.Errorf("StateTopic = %q", payload.StateTopic)
	}
	if payload.AvailabilityTopic != testStatusTopic {
		t.Errorf("AvailabilityTopic = %q", payload.AvailabilityTopic)
	}
	if payload.Device.Name != deviceName || payload.Origin.Name != testOriginName {
		t.Errorf("device/origin not propagated: %+v %+v", payload.Device, payload.Origin)
	}

	// Two entities plus last seen.
	if len(payload.Components) != len(builderEntities())+1 {
		t.Fatalf("got %d components, want %d", len(payload.Components), len(builderEntities())+1)
	}
}

func TestBuilderEntities(t *testing.T) {
	payload := buildTestPayload()

	salt, ok := payload.Components["aa_bb_cc_dd_ee_ff_salt_remaining"]
	if !ok {
		t.Fatal("missing salt_remaining component")
	}
	if salt.Icon != "mdi:water" {
		t.Errorf("override not applied, Icon = %q", salt.Icon)
	}
	if salt.ExpireAfter != 3600 || !salt.ForceUpdate {
		t.Errorf("override not applied: %+v", salt)
	}
	if salt.UnitOfMeasurement != "lb" || salt.ValueTemplate != "{{ value_json['salt_remaining'] }}" {
		t.Errorf("entity metadata not applied: %+v", salt)
	}

	regen, ok := payload.Components["aa_bb_cc_dd_ee_ff_regen_active"]
	if !ok {
		t.Fatal("missing regen_active component")
	}
	if regen.Platform != PlatformBinarySensor {
		t.Errorf("Platform = %q, want %q", regen.Platform, PlatformBinarySensor)
	}
	if regen.JSONAttributesTopic != "csi/aa_bb_cc_dd_ee_ff/attributes" {
		t.Errorf("JSONAttributesTopic = %q", regen.JSONAttributesTopic)
	}

	lastSeen, ok := payload.Components["aa_bb_cc_dd_ee_ff_lastseen"]
	if !ok {
		t.Fatal("missing lastseen component")
	}
	if lastSeen.DeviceClass != DeviceClassTimestamp || lastSeen.ValueTemplate != "{{ value_json['lastseen'] }}" {
		t.Errorf("last seen component = %+v", lastSeen)
	}
	if lastSeen.JSONAttributesTopic != "" {
		t.Error("last seen component must not carry the attributes topic")
	}
}

func TestBuilderWithoutOverrideAndMissingAttributesTarget(t *testing.T) {
	payload := NewBuilder(testDeviceID).
		AddEntities([]Entity{{ObjectID: objectIDReading, Name: "Reading", Platform: PlatformSensor}}, nil).
		WithAttributesTopic(testBaseTopic, "does_not_exist").
		Build()

	if len(payload.Components) != 1 {
		t.Fatalf("got %d components, want 1", len(payload.Components))
	}

	reading := payload.Components["aa_bb_cc_dd_ee_ff_reading"]
	if reading.JSONAttributesTopic != "" {
		t.Error("WithAttributesTopic must not attach a topic to a missing component")
	}
}

func TestAddComponentAndQoS(t *testing.T) {
	payload := NewBuilder(testDeviceID).
		WithQoS(0).
		AddComponent(objectIDReading, Component{Platform: PlatformSensor, ValueTemplate: ValueTemplate("reading")}).
		Build()

	if payload.QoS != 0 {
		t.Errorf("QoS = %d, want 0", payload.QoS)
	}
	if _, ok := payload.Components["aa_bb_cc_dd_ee_ff_reading"]; !ok {
		t.Error("AddComponent did not store the component under the device key")
	}
}

func TestPayloadJSONRoundTrip(t *testing.T) {
	payload := NewBuilder(testDeviceID).
		WithDevice(DeviceInfo{
			Identifiers:  testIdentifier,
			Name:         deviceName,
			Manufacturer: "Test Mfg",
			Model:        "Model X",
			SWVersion:    "1.0.0",
			SerialNumber: "AA:BB:CC:DD:EE:FF",
			HWVersion:    "1.0",
		}).
		WithOrigin(OriginInfo{Name: testOriginName, SWVersion: "1.0.0", SupportURL: "https://example.invalid"}).
		WithTopics(testBaseTopic).
		AddEntities([]Entity{{
			ObjectID: objectIDReading,
			Name:     "Reading",
			Platform: PlatformSensor,
		}}, nil).
		AddLastSeen().
		Build()

	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Failed to marshal Payload: %v", err)
	}

	var decoded Payload
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal Payload: %v", err)
	}

	if decoded.Device.Name != payload.Device.Name {
		t.Errorf("device name = %q, want %q", decoded.Device.Name, payload.Device.Name)
	}
	if decoded.Origin.SupportURL != payload.Origin.SupportURL {
		t.Errorf("support url = %q, want %q", decoded.Origin.SupportURL, payload.Origin.SupportURL)
	}
	if len(decoded.Components) != len(payload.Components) {
		t.Errorf("got %d components, want %d", len(decoded.Components), len(payload.Components))
	}
	if decoded.QoS != payload.QoS {
		t.Errorf("QoS = %d, want %d", decoded.QoS, payload.QoS)
	}
}

func TestMinimalPayloadOmitsEmptyOptionalFields(t *testing.T) {
	// Home Assistant validates origin.support_url as a URL, so an empty
	// string is not merely noise: it fails discovery. Empty device metadata
	// also shows up as blank entries in the device registry.
	payload := Payload{
		Device: DeviceInfo{Identifiers: testIdentifier, Name: deviceName},
		Origin: OriginInfo{Name: testOriginName},
		Components: map[string]Component{
			"aa_bb_cc_dd_ee_ff_reading": {
				Platform:      PlatformSensor,
				ValueTemplate: ValueTemplate("reading"),
				UniqueID:      "aa_bb_cc_dd_ee_ff_reading",
			},
		},
		StateTopic: StateTopic(testBaseTopic, testDeviceID),
	}

	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Failed to marshal Payload: %v", err)
	}

	var decoded struct {
		Device     map[string]any            `json:"device"`
		Origin     map[string]any            `json:"origin"`
		Components map[string]map[string]any `json:"components"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal Payload: %v", err)
	}

	for _, key := range []string{"manufacturer", "model", "sw_version", "serial_number", "hw_version"} {
		if _, ok := decoded.Device[key]; ok {
			t.Errorf("device.%s should be omitted when empty", key)
		}
	}

	for _, key := range []string{"sw_version", "support_url"} {
		if _, ok := decoded.Origin[key]; ok {
			t.Errorf("origin.%s should be omitted when empty", key)
		}
	}

	component, ok := decoded.Components["aa_bb_cc_dd_ee_ff_reading"]
	if !ok {
		t.Fatal("component aa_bb_cc_dd_ee_ff_reading missing from the payload")
	}
	if _, ok := component["name"]; ok {
		t.Error("component.name should be omitted when empty")
	}
}

func TestComponentSupportsExtendedFields(t *testing.T) {
	enabled := false
	component := Component{
		Platform:               PlatformBinarySensor,
		Name:                   "Pump",
		ValueTemplate:          ValueTemplate("pump"),
		UniqueID:               "dev_pump",
		JSONAttributesTemplate: "{{ value_json.attributes }}",
		EntityCategory:         "diagnostic",
		EnabledByDefault:       &enabled,
		PayloadOn:              "1",
		PayloadOff:             "0",
		CommandTopic:           "cmd/dev/pump",
		Options:                []string{"auto", "manual"},
		DefaultEntityID:        "binary_sensor.pump",
	}

	data, err := json.Marshal(component)
	if err != nil {
		t.Fatalf("Failed to marshal component: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal component: %v", err)
	}

	want := map[string]any{
		"json_attributes_template": "{{ value_json.attributes }}",
		"entity_category":          "diagnostic",
		"enabled_by_default":       false,
		"payload_on":               "1",
		"payload_off":              "0",
		"command_topic":            "cmd/dev/pump",
		"default_entity_id":        "binary_sensor.pump",
	}
	for key, value := range want {
		if decoded[key] != value {
			t.Errorf("component.%s = %v, want %v", key, decoded[key], value)
		}
	}

	options, ok := decoded["options"].([]any)
	if !ok || len(options) != 2 || options[0] != "auto" || options[1] != "manual" {
		t.Errorf("component.options = %v, want [auto manual]", decoded["options"])
	}
}

func TestComponentExtraOverridesTypedFields(t *testing.T) {
	component := Component{
		Platform:      PlatformSensor,
		Name:          "Reading Sensor",
		ValueTemplate: ValueTemplate("reading"),
		UniqueID:      "dev_reading",
		Extra: map[string]any{
			"name":            "Overridden",
			"entity_category": "config",
			"custom_field":    42,
		},
	}

	data, err := json.Marshal(component)
	if err != nil {
		t.Fatalf("Failed to marshal component: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal component: %v", err)
	}

	if decoded["name"] != "Overridden" {
		t.Errorf("component.name = %v, want Overridden", decoded["name"])
	}
	if decoded["entity_category"] != "config" {
		t.Errorf("component.entity_category = %v, want config", decoded["entity_category"])
	}
	if decoded["custom_field"] != float64(42) {
		t.Errorf("component.custom_field = %v, want 42", decoded["custom_field"])
	}
}

func TestDeviceInfoExtendedFieldsAndExtra(t *testing.T) {
	device := DeviceInfo{
		Identifiers:      "device-main",
		Name:             deviceName,
		ModelID:          "model-x",
		ConfigurationURL: "https://example.invalid/device",
		ViaDevice:        "hub",
		SuggestedArea:    "Kitchen",
		Connections:      [][]string{{"mac", "aa:bb:cc:dd:ee:ff"}},
		// Home Assistant accepts a list where the struct holds one string, so
		// Extra must be able to replace the typed field.
		Extra: map[string]any{"identifiers": []string{"device-a", "device-b"}},
	}

	data, err := json.Marshal(device)
	if err != nil {
		t.Fatalf("Failed to marshal device: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal device: %v", err)
	}

	want := map[string]any{
		"model_id":          "model-x",
		"configuration_url": "https://example.invalid/device",
		"via_device":        "hub",
		"suggested_area":    "Kitchen",
	}
	for key, value := range want {
		if decoded[key] != value {
			t.Errorf("device.%s = %v, want %v", key, decoded[key], value)
		}
	}

	identifiers, ok := decoded["identifiers"].([]any)
	if !ok || len(identifiers) != 2 || identifiers[0] != "device-a" || identifiers[1] != "device-b" {
		t.Errorf("device.identifiers = %v, want [device-a device-b]", decoded["identifiers"])
	}

	connection, ok := decoded["connections"].([]any)
	if !ok || len(connection) != 1 {
		t.Fatalf("device.connections = %v, want one connection", decoded["connections"])
	}
}

func TestPayloadExtraMergesRootFields(t *testing.T) {
	payload := NewBuilder(testDeviceID).
		WithDevice(DeviceInfo{Identifiers: testIdentifier, Name: deviceName}).
		WithOrigin(OriginInfo{Name: testOriginName}).
		WithTopics(testBaseTopic).
		WithExtra(map[string]any{
			"availability": []map[string]string{{
				"topic":             testStatusTopic,
				"payload_available": "online",
			}},
			"encoding": "utf-8",
		}).
		Build()

	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Failed to marshal Payload: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal Payload: %v", err)
	}

	if decoded["encoding"] != "utf-8" {
		t.Errorf("encoding = %v, want utf-8", decoded["encoding"])
	}

	availability, ok := decoded["availability"].([]any)
	if !ok || len(availability) != 1 {
		t.Fatalf("availability = %v, want the list form from Extra", decoded["availability"])
	}
	entry, ok := availability[0].(map[string]any)
	if !ok || entry["topic"] != testStatusTopic {
		t.Errorf("availability[0] = %v, want topic csi/status", availability[0])
	}

	// The map itself is not part of the MQTT payload.
	if _, ok := decoded["Extra"]; ok {
		t.Error("Payload.Extra was serialized as a field")
	}
}

func TestPayloadExtraOverridesModelledField(t *testing.T) {
	payload := Payload{
		StateTopic: "csi/original/state",
		Extra:      map[string]any{"state_topic": "csi/override/state"},
	}

	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Failed to marshal Payload: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Failed to unmarshal Payload: %v", err)
	}

	if decoded["state_topic"] != "csi/override/state" {
		t.Errorf("state_topic = %v, want the Extra override", decoded["state_topic"])
	}
}

func TestComponentJSONOmitEmpty(t *testing.T) {
	component := Component{
		Platform:      PlatformSensor,
		Name:          "Test",
		ValueTemplate: "{{ value }}",
		UniqueID:      "test",
	}

	data, err := json.Marshal(component)
	if err != nil {
		t.Fatalf("Failed to marshal component: %v", err)
	}

	jsonStr := string(data)

	for _, key := range []string{
		"json_attributes_topic",
		"device_class",
		"state_class",
		"unit_of_measurement",
		"icon",
		"expire_after",
		"force_update",
		"suggested_display_precision",
	} {
		if strings.Contains(jsonStr, `"`+key+`"`) {
			t.Errorf("%s should be omitted when empty", key)
		}
	}
}

func TestComponentKeepsSuggestedDisplayPrecision(t *testing.T) {
	component := Component{
		Platform:                  PlatformSensor,
		ValueTemplate:             "{{ value_json['present_flow'] }}",
		SuggestedDisplayPrecision: 2,
	}

	data, err := json.Marshal(component)
	if err != nil {
		t.Fatalf("Failed to marshal component: %v", err)
	}

	if !strings.Contains(string(data), `"suggested_display_precision":2`) {
		t.Errorf("suggested_display_precision missing from %s", data)
	}
}
