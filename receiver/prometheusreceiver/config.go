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

package prometheusreceiver // import "github.com/elastic/opentelemetry-collector-components/receiver/prometheusreceiver"

import (
	"fmt"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/prometheusreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"

	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver"
)

const passthroughKey = "passthrough"

// upstreamOnlyKeys are options of the upstream Prometheus receiver that the prometheusscrape receiver
// does not have. They are rejected in passthrough mode instead of being silently ignored.
var upstreamOnlyKeys = []string{
	"trim_metric_suffixes",
	"api_server",
	"scrape_on_shutdown",
	"initial_scrape_offset",
	"discovery_reload_on_startup",
}

// Config is the configuration of the prometheus receiver. Besides the passthrough option, it holds the
// configuration of the receiver it wraps, which is written at the same level:
//
//   - passthrough: false (default): the configuration of the upstream Prometheus receiver.
//   - passthrough: true: the configuration of the prometheusscrape receiver.
//
// Both accept "config" and "target_allocator", so configuration rewritten by the OpenTelemetry operator
// works in both modes.
type Config struct {
	// Passthrough selects the prometheusscrape receiver, which keeps the Prometheus schema
	// (metric names and labels) instead of translating it to OpenTelemetry.
	Passthrough bool `mapstructure:"passthrough"`

	// inner is the configuration of the wrapped receiver.
	inner component.Config
}

var (
	_ confmap.Unmarshaler = (*Config)(nil)
	_ confmap.Marshaler   = (*Config)(nil)
)

func newConfig() *Config {
	return &Config{inner: upstream.NewFactory().CreateDefaultConfig()}
}

// Unmarshal implements confmap.Unmarshaler.
func (cfg *Config) Unmarshal(conf *confmap.Conf) error {
	raw := conf.ToStringMap()
	cfg.Passthrough = false
	if v, ok := raw[passthroughKey]; ok {
		b, isBool := v.(bool)
		if !isBool {
			return fmt.Errorf("%q must be a boolean, got %T", passthroughKey, v)
		}
		cfg.Passthrough = b
		delete(raw, passthroughKey)
	}

	if !cfg.Passthrough {
		cfg.inner = upstream.NewFactory().CreateDefaultConfig()
		return confmap.NewFromStringMap(raw).Unmarshal(cfg.inner)
	}

	for _, key := range upstreamOnlyKeys {
		if _, ok := raw[key]; ok {
			return fmt.Errorf("%q is not supported with %s: true, as it is an option of the upstream Prometheus receiver", key, passthroughKey)
		}
	}
	cfg.inner = prometheusscrapereceiver.NewFactory().CreateDefaultConfig()
	return confmap.NewFromStringMap(raw).Unmarshal(cfg.inner)
}

// Marshal implements confmap.Marshaler.
func (cfg *Config) Marshal(conf *confmap.Conf) error {
	if err := conf.Marshal(cfg.inner); err != nil {
		return err
	}
	if cfg.Passthrough {
		return conf.Merge(confmap.NewFromStringMap(map[string]any{passthroughKey: true}))
	}
	return nil
}

// Validate validates the configuration of the wrapped receiver.
func (cfg *Config) Validate() error {
	return confmap.Validate(cfg.inner)
}
