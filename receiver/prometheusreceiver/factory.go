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
	"context"
	"fmt"

	upstream "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/prometheusreceiver"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"

	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusreceiver/internal/metadata"
	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver"
)

// NewFactory creates a factory for the prometheus receiver. The receiver is registered under the same type as
// the upstream one so that tooling that only knows the "prometheus" receiver, like the OpenTelemetry operator
// and its target allocator, keeps working.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		func() component.Config { return newConfig() },
		receiver.WithMetrics(createMetrics, metadata.MetricsStability),
	)
}

func createMetrics(ctx context.Context, set receiver.Settings, cfg component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	c, ok := cfg.(*Config)
	if !ok {
		return nil, fmt.Errorf("unexpected config type %T", cfg)
	}
	if c.Passthrough {
		// The factory is created with the type of the wrapper, so that the receiver ID is accepted and
		// the telemetry of the receiver keeps its prometheus/<name> identity.
		return prometheusscrapereceiver.NewFactoryWithType(metadata.Type).CreateMetrics(ctx, set, c.inner, next)
	}
	return upstream.NewFactory().CreateMetrics(ctx, set, c.inner, next)
}
