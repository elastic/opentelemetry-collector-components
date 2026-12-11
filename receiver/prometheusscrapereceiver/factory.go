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

package prometheusscrapereceiver // import "github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver"

import (
	"context"
	"fmt"

	promconfig "github.com/prometheus/prometheus/config"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver/internal/metadata"
	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver/internal/targetallocator"
)

// NewFactory creates a new prometheusscrape receiver factory.
func NewFactory() receiver.Factory {
	return NewFactoryWithType(metadata.Type)
}

// NewFactoryWithType creates a receiver factory identical to the one of NewFactory but registered under the
// given component type. It allows other components to embed this receiver under their own type, as a factory
// only creates receivers whose ID has the type of the factory.
func NewFactoryWithType(componentType component.Type) receiver.Factory {
	return receiver.NewFactory(
		componentType,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		// A default Prometheus configuration lets the receiver run with only a target_allocator set, as the
		// scrape jobs are then provided by the target allocator.
		PrometheusConfig: &PromConfig{
			GlobalConfig: promconfig.DefaultGlobalConfig,
		},
		// The target allocator is only enabled when it is present in the configuration.
		TargetAllocator: configoptional.Default(targetallocator.Config{
			ClientConfig: confighttp.NewDefaultClientConfig(),
		}),
	}
}

func createMetricsReceiver(
	_ context.Context,
	set receiver.Settings,
	cfg component.Config,
	nextConsumer consumer.Metrics,
) (receiver.Metrics, error) {
	rCfg := cfg.(*Config)
	if rCfg.PrometheusConfig == nil {
		return nil, fmt.Errorf("%s: config is required", metadata.Type)
	}
	return newReceiver(set, rCfg, nextConsumer)
}
