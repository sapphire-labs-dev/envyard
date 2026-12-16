package model

import (
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestConsulEntryIsANameOrMore(t *testing.T) {
	for text, want := range map[string]ConsulEntry{
		"consul: devices": {Name: "devices"},
		"consul: { name: devices, tags: [http, v1] }": {Name: "devices", Tags: []string{"http", "v1"}},
		"consul: { tags: [http] }":                    {Tags: []string{"http"}},
	} {
		var p Provides
		if err := yaml.Unmarshal([]byte(text), &p); err != nil || !reflect.DeepEqual(p.Consul, want) {
			t.Errorf("%s: %+v, %v", text, p.Consul, err)
		}
	}
}
