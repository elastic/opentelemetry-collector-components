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
	_ confmap.Marshaler   = Config{}
)

func newConfig() *Config {
	return &Config{inner: upstream.NewFactory().CreateDefaultConfig()}
}

// Unmarshal implements confmap.Unmarshaler. The passthrough option is removed from conf and the rest is
// decoded directly into the selected receiver's config, whose strict decoder rejects unknown keys.
func (cfg *Config) Unmarshal(conf *confmap.Conf) error {
	cfg.Passthrough = false
	if conf.IsSet(passthroughKey) {
		b, isBool := conf.Get(passthroughKey).(bool)
		if !isBool {
			return fmt.Errorf("%q must be a boolean, got %T", passthroughKey, conf.Get(passthroughKey))
		}
		cfg.Passthrough = b
		conf.Delete(passthroughKey)
	}

	if cfg.Passthrough {
		cfg.inner = prometheusscrapereceiver.NewFactory().CreateDefaultConfig()
	} else {
		cfg.inner = upstream.NewFactory().CreateDefaultConfig()
	}
	if err := conf.Unmarshal(cfg.inner); err != nil {
		return fmt.Errorf("invalid configuration with %s: %t: %w", passthroughKey, cfg.Passthrough, err)
	}
	return nil
}

// Marshal implements confmap.Marshaler. It has a value receiver on purpose: the confmap encoder dereferences
// pointers before looking for the interface, so a pointer receiver would be skipped and the wrapped
// configuration would be dropped from the printed configuration.
//
//nolint:recvcheck // see above
func (cfg Config) Marshal(conf *confmap.Conf) error {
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
