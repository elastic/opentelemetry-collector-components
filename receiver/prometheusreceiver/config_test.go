// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package prometheusreceiver

import (
	"context"
	"testing"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/prometheusreceiver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusreceiver/internal/metadata"
	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver"
)

var scrapeConfigs = map[string]any{
	"scrape_configs": []any{map[string]any{
		"job_name":       "test",
		"static_configs": []any{map[string]any{"targets": []any{"localhost:9100"}}},
	}},
}

// operatorConfig is what the OpenTelemetry operator leaves in the receiver: the scrape configs are moved to the
// target allocator. The collector_id is a string that looks like a number, as when expanded from an env var.
func operatorConfig() map[string]any {
	return map[string]any{
		"target_allocator": map[string]any{
			"endpoint":     "http://collector-targetallocator:80",
			"interval":     "30s",
			"collector_id": "123",
		},
	}
}

func with(m map[string]any, kv ...any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		out[k] = v
	}
	for i := 0; i < len(kv); i += 2 {
		out[kv[i].(string)] = kv[i+1]
	}
	return out
}

func TestModeSelection(t *testing.T) {
	for _, tc := range []struct {
		name        string
		raw         map[string]any
		passthrough bool
		inner       any
		errContains string
	}{
		{name: "default is upstream", raw: with(nil, "config", scrapeConfigs), inner: &upstream.Config{}},
		{name: "explicit false is upstream", raw: with(nil, "passthrough", false, "config", scrapeConfigs), inner: &upstream.Config{}},
		{name: "passthrough", raw: with(nil, "passthrough", true, "config", scrapeConfigs), passthrough: true, inner: &prometheusscrapereceiver.Config{}},
		{name: "upstream operator config", raw: operatorConfig(), inner: &upstream.Config{}},
		{name: "passthrough operator config", raw: with(operatorConfig(), "passthrough", true), passthrough: true, inner: &prometheusscrapereceiver.Config{}},
		{name: "static job and allocator", raw: with(operatorConfig(), "config", scrapeConfigs), inner: &upstream.Config{}},
		{name: "passthrough static job and allocator", raw: with(operatorConfig(), "passthrough", true, "config", scrapeConfigs), passthrough: true, inner: &prometheusscrapereceiver.Config{}},
		{name: "upstream option", raw: with(nil, "config", scrapeConfigs, "trim_metric_suffixes", true), inner: &upstream.Config{}},
		{name: "passthrough not a bool", raw: with(nil, "passthrough", "yes", "config", scrapeConfigs), errContains: "must be a boolean"},
		{name: "upstream only option with passthrough", raw: with(nil, "passthrough", true, "config", scrapeConfigs, "api_server", map[string]any{"enabled": true}),
			errContains: "invalid configuration with passthrough: true: "},
		{name: "no scrape source", raw: with(nil), inner: &upstream.Config{}, errContains: "no Prometheus scrape_configs"},
		{name: "passthrough no scrape source", raw: with(nil, "passthrough", true), passthrough: true, inner: &prometheusscrapereceiver.Config{}, errContains: "no Prometheus scrape_configs"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := NewFactory().CreateDefaultConfig().(*Config)
			err := confmap.NewFromStringMap(tc.raw).Unmarshal(cfg)
			if err == nil {
				err = xconfmapValidate(cfg)
			}
			if tc.errContains != "" {
				require.ErrorContains(t, err, tc.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.passthrough, cfg.Passthrough)
			assert.IsType(t, tc.inner, cfg.inner)

			// The receiver can be created under the prometheus ID.
			set := receivertest.NewNopSettings(metadata.Type)
			set.ID = component.NewID(metadata.Type)
			r, err := NewFactory().CreateMetrics(context.Background(), set, cfg, consumertest.NewNop())
			require.NoError(t, err)
			require.NotNil(t, r)
		})
	}
}

func xconfmapValidate(cfg component.Config) error { return confmap.Validate(cfg) }

func TestPassthroughRejectsUpstreamOnlyOptions(t *testing.T) {
	for key, value := range map[string]any{
		"trim_metric_suffixes":        true,
		"api_server":                  map[string]any{"enabled": true},
		"scrape_on_shutdown":          true,
		"initial_scrape_offset":       "1s",
		"discovery_reload_on_startup": true,
	} {
		t.Run(key, func(t *testing.T) {
			cfg := NewFactory().CreateDefaultConfig().(*Config)
			err := confmap.NewFromStringMap(with(nil, "passthrough", true, "config", scrapeConfigs, key, value)).Unmarshal(cfg)
			require.ErrorContains(t, err, "invalid configuration with passthrough: true")
			require.ErrorContains(t, err, key)
		})
	}
}

// The configuration printed by the collector (for instance by `print-config`) must keep the wrapped receiver's
// settings and decode again to the same mode.
func TestMarshalRoundTrip(t *testing.T) {
	type block struct {
		Receivers map[component.ID]component.Config `mapstructure:"receivers"`
	}
	for _, passthrough := range []bool{false, true} {
		raw := with(operatorConfig(), "config", scrapeConfigs)
		if passthrough {
			raw["passthrough"] = true
		}
		cfg := NewFactory().CreateDefaultConfig().(*Config)
		require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(cfg))

		out := confmap.New()
		require.NoError(t, out.Marshal(block{Receivers: map[component.ID]component.Config{component.NewID(metadata.Type): cfg}}))
		receiver := out.Get("receivers::prometheus")
		require.NotNil(t, receiver)
		sub, err := confmap.NewFromStringMap(map[string]any{"r": receiver}).Sub("r")
		require.NoError(t, err)
		assert.True(t, sub.IsSet("config"), "passthrough=%v: %v", passthrough, sub.ToStringMap())
		assert.True(t, sub.IsSet("target_allocator"), "passthrough=%v: %v", passthrough, sub.ToStringMap())

		decoded := NewFactory().CreateDefaultConfig().(*Config)
		require.NoError(t, sub.Unmarshal(decoded), "passthrough=%v", passthrough)
		require.NoError(t, confmap.Validate(decoded), "passthrough=%v", passthrough)
		assert.Equal(t, passthrough, decoded.Passthrough)
		assert.IsType(t, cfg.inner, decoded.inner)
	}
}
