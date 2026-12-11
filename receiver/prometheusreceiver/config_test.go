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
	"testing"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/prometheusreceiver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/confmap"

	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver"
)

var scrapeConfigs = map[string]any{
	"scrape_configs": []any{map[string]any{
		"job_name":       "test",
		"static_configs": []any{map[string]any{"targets": []any{"localhost:9100"}}},
	}},
}

func unmarshal(t *testing.T, raw map[string]any) (*Config, error) {
	t.Helper()
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	err := confmap.NewFromStringMap(raw).Unmarshal(cfg)
	return cfg, err
}

func TestDefaultIsUpstream(t *testing.T) {
	cfg, err := unmarshal(t, map[string]any{"config": scrapeConfigs, "trim_metric_suffixes": true})
	require.NoError(t, err)
	require.NoError(t, confmap.Validate(cfg))
	assert.False(t, cfg.Passthrough)
	inner, ok := cfg.inner.(*upstream.Config)
	require.True(t, ok, "got %T", cfg.inner)
	assert.True(t, inner.TrimMetricSuffixes)
}

func TestPassthroughIsScrapeReceiver(t *testing.T) {
	cfg, err := unmarshal(t, map[string]any{"passthrough": true, "config": scrapeConfigs})
	require.NoError(t, err)
	require.NoError(t, confmap.Validate(cfg))
	assert.True(t, cfg.Passthrough)
	inner, ok := cfg.inner.(*prometheusscrapereceiver.Config)
	require.True(t, ok, "got %T", cfg.inner)
	assert.Len(t, inner.PrometheusConfig.ScrapeConfigs, 1)
}

func TestExplicitPassthroughFalse(t *testing.T) {
	cfg, err := unmarshal(t, map[string]any{"passthrough": false, "config": scrapeConfigs})
	require.NoError(t, err)
	assert.IsType(t, &upstream.Config{}, cfg.inner)
}

func TestPassthroughNotBool(t *testing.T) {
	_, err := unmarshal(t, map[string]any{"passthrough": "yes", "config": scrapeConfigs})
	require.ErrorContains(t, err, "must be a boolean")
}

func TestPassthroughRejectsUpstreamOnlyOptions(t *testing.T) {
	for key, value := range map[string]any{
		"trim_metric_suffixes":        true,
		"api_server":                  map[string]any{"enabled": true},
		"scrape_on_shutdown":          true,
		"initial_scrape_offset":       "1s",
		"discovery_reload_on_startup": true,
	} {
		t.Run(key, func(t *testing.T) {
			_, err := unmarshal(t, map[string]any{"passthrough": true, "config": scrapeConfigs, key: value})
			require.ErrorContains(t, err, key)
			// The same option is fine for the upstream receiver.
			_, err = unmarshal(t, map[string]any{"config": scrapeConfigs, key: value})
			require.NoError(t, err)
		})
	}
}

// The operator moves the scrape configs to the target allocator and leaves only a target_allocator block.
func TestOperatorRewrittenConfig(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		cfg, err := unmarshal(t, map[string]any{
			"passthrough": passthrough,
			"target_allocator": map[string]any{
				"endpoint":     "http://collector-targetallocator:80",
				"interval":     "30s",
				"collector_id": "collector-0",
			},
		})
		require.NoError(t, err, "passthrough=%v", passthrough)
		require.NoError(t, confmap.Validate(cfg), "passthrough=%v", passthrough)
	}
}

func TestValidationOfWrappedConfig(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		cfg, err := unmarshal(t, map[string]any{"passthrough": passthrough})
		require.NoError(t, err)
		// Neither scrape configs nor a target allocator.
		require.Error(t, confmap.Validate(cfg), "passthrough=%v", passthrough)
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	cfg, err := unmarshal(t, map[string]any{"passthrough": true, "config": scrapeConfigs})
	require.NoError(t, err)
	conf := confmap.New()
	require.NoError(t, conf.Marshal(cfg))
	assert.Equal(t, true, conf.ToStringMap()["passthrough"])
}
