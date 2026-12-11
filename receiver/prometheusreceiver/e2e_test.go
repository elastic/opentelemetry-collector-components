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
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goccy/go-yaml"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

const fixture = `# HELP http_requests_total Total requests.
# TYPE http_requests_total counter
http_requests_total{code="200"} 10
# HELP temp Temperature.
# TYPE temp gauge
temp 21.5
# HELP lat Latency.
# TYPE lat histogram
lat_bucket{le="1.0"} 2
lat_bucket{le="+Inf"} 3
lat_sum 1.5
lat_count 3
`

type target struct {
	srv     *httptest.Server
	scrapes atomic.Int32
}

func newTarget(t *testing.T) *target {
	t.Helper()
	tg := &target{}
	tg.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		tg.scrapes.Add(1)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(fixture))
	}))
	t.Cleanup(tg.srv.Close)
	return tg
}

func (tg *target) address() string { return strings.TrimPrefix(tg.srv.URL, "http://") }

// row is one metric of the received data, flattened with its resource and datapoint attributes.
type row struct {
	name     string
	typ      pmetric.MetricType
	resource map[string]string
	dp       map[string]string
}

func attrs(m pcommon.Map) map[string]string {
	out := map[string]string{}
	for k, v := range m.All() {
		out[k] = v.AsString()
	}
	return out
}

func rows(sink *consumertest.MetricsSink) []row {
	var out []row
	for _, md := range sink.AllMetrics() {
		for i := range md.ResourceMetrics().Len() {
			rm := md.ResourceMetrics().At(i)
			res := attrs(rm.Resource().Attributes())
			for j := range rm.ScopeMetrics().Len() {
				ms := rm.ScopeMetrics().At(j).Metrics()
				for k := range ms.Len() {
					m := ms.At(k)
					var dpAttrs []map[string]string
					switch m.Type() {
					case pmetric.MetricTypeGauge:
						for d := range m.Gauge().DataPoints().Len() {
							dpAttrs = append(dpAttrs, attrs(m.Gauge().DataPoints().At(d).Attributes()))
						}
					case pmetric.MetricTypeSum:
						for d := range m.Sum().DataPoints().Len() {
							dpAttrs = append(dpAttrs, attrs(m.Sum().DataPoints().At(d).Attributes()))
						}
					case pmetric.MetricTypeHistogram:
						for d := range m.Histogram().DataPoints().Len() {
							dpAttrs = append(dpAttrs, attrs(m.Histogram().DataPoints().At(d).Attributes()))
						}
					default:
					}
					for _, a := range dpAttrs {
						out = append(out, row{m.Name(), m.Type(), res, a})
					}
				}
			}
		}
	}
	return out
}

func findRow(rs []row, name string, match func(row) bool) (row, bool) {
	for _, r := range rs {
		if r.name == name && (match == nil || match(r)) {
			return r, true
		}
	}
	return row{}, false
}

type mode struct {
	name        string
	passthrough bool
}

var modes = []mode{{"upstream", false}, {"passthrough", true}}

// start builds the receiver from raw configuration exactly as the collector does: through the factory
// default config and confmap.
func start(t *testing.T, raw map[string]any) *consumertest.MetricsSink {
	t.Helper()
	f := NewFactory()
	cfg := f.CreateDefaultConfig()
	require.NoError(t, confmap.NewFromStringMap(raw).Unmarshal(cfg))
	require.NoError(t, confmap.Validate(cfg))

	sink := new(consumertest.MetricsSink)
	r, err := f.CreateMetrics(context.Background(), receivertest.NewNopSettings(f.Type()), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })
	return sink
}

func scrapeJob(tg *target) map[string]any {
	return map[string]any{
		"scrape_configs": []any{map[string]any{
			"job_name":        "e2e",
			"scrape_interval": "100ms",
			"scrape_timeout":  "90ms",
			"static_configs":  []any{map[string]any{"targets": []any{tg.address()}}},
		}},
	}
}

func waitFor(t *testing.T, sink *consumertest.MetricsSink, name string, match func(row) bool) {
	t.Helper()
	require.Eventuallyf(t, func() bool {
		_, ok := findRow(rows(sink), name, match)
		return ok
	}, 15*time.Second, 50*time.Millisecond, "metric %s not received", name)
}

// assertShape checks the data has the schema of the selected mode.
func assertShape(t *testing.T, m mode, sink *consumertest.MetricsSink, job, instance string) {
	t.Helper()
	var rs []row
	for _, r := range rows(sink) {
		// The job is a datapoint label in passthrough mode and the service.name resource attribute otherwise.
		if r.dp["job"] == job || r.resource["service.name"] == job {
			rs = append(rs, r)
		}
	}
	if m.passthrough {
		// Prometheus schema: no resource attributes, job and instance are labels, classic histograms stay flat.
		r, ok := findRow(rs, "http_requests_total", nil)
		require.True(t, ok)
		assert.Empty(t, r.resource)
		assert.Equal(t, job, r.dp["job"])
		assert.Equal(t, instance, r.dp["instance"])
		assert.Equal(t, "200", r.dp["code"])

		_, ok = findRow(rs, "lat_bucket", func(r row) bool { return r.dp["le"] == "1.0" })
		assert.True(t, ok, "lat_bucket series expected in passthrough mode")
		_, ok = findRow(rs, "lat", nil)
		assert.False(t, ok, "lat must not be assembled into a histogram in passthrough mode")
		up, ok := findRow(rs, "up", nil)
		require.True(t, ok)
		assert.Equal(t, instance, up.dp["instance"])
		return
	}
	// OpenTelemetry schema: job and instance move to the resource, histograms are assembled.
	r, ok := findRow(rs, "http_requests_total", nil)
	require.True(t, ok)
	assert.Equal(t, job, r.resource["service.name"])
	assert.Equal(t, instance, r.resource["service.instance.id"])
	assert.NotContains(t, r.dp, "job")
	h, ok := findRow(rs, "lat", nil)
	require.True(t, ok, "lat histogram expected in upstream mode")
	assert.Equal(t, pmetric.MetricTypeHistogram, h.typ)
	_, ok = findRow(rs, "lat_bucket", nil)
	assert.False(t, ok)
}

func TestE2EStaticScrape(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			tg := newTarget(t)
			sink := start(t, map[string]any{"passthrough": m.passthrough, "config": scrapeJob(tg)})
			waitFor(t, sink, "temp", nil)
			waitFor(t, sink, "up", nil)
			assertShape(t, m, sink, "e2e", tg.address())
		})
	}
}

func TestE2EShutdownStopsScraping(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			tg := newTarget(t)
			f := NewFactory()
			cfg := f.CreateDefaultConfig()
			require.NoError(t, confmap.NewFromStringMap(map[string]any{"passthrough": m.passthrough, "config": scrapeJob(tg)}).Unmarshal(cfg))
			sink := new(consumertest.MetricsSink)
			r, err := f.CreateMetrics(context.Background(), receivertest.NewNopSettings(f.Type()), cfg, sink)
			require.NoError(t, err)
			require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
			waitFor(t, sink, "temp", nil)
			require.NoError(t, r.Shutdown(context.Background()))

			n := tg.scrapes.Load()
			time.Sleep(400 * time.Millisecond)
			assert.Equal(t, n, tg.scrapes.Load(), "scrapes continued after shutdown")
		})
	}
}

// mockTargetAllocator serves what the OpenTelemetry target allocator serves to a collector: the scrape
// configs of the jobs on /scrape_configs and the targets of every job on /jobs/<job>/targets.
type mockTargetAllocator struct {
	srv *httptest.Server

	mu           sync.Mutex
	targets      map[string]string // job name -> address of its only target
	collectorIDs map[string]struct{}
}

func newMockTargetAllocator(t *testing.T, targets map[string]string) *mockTargetAllocator {
	t.Helper()
	ta := &mockTargetAllocator{targets: targets, collectorIDs: map[string]struct{}{}}
	ta.srv = httptest.NewServer(ta)
	t.Cleanup(ta.srv.Close)
	return ta
}

func (ta *mockTargetAllocator) seenCollectorIDs() []string {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	return append([]string(nil), mapKeys(ta.collectorIDs)...)
}

func mapKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func (ta *mockTargetAllocator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	if r.URL.Path == "/scrape_configs" {
		out := map[string]any{}
		for name := range ta.targets {
			out[name] = map[string]any{"job_name": name, "scrape_interval": "100ms", "scrape_timeout": "90ms"}
		}
		data, err := yaml.Marshal(out)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(data)
		return
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, "/jobs/"); ok {
		address, found := ta.targets[strings.TrimSuffix(rest, "/targets")]
		if !found {
			http.NotFound(w, r)
			return
		}
		ta.collectorIDs[r.URL.Query().Get("collector_id")] = struct{}{}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]*targetgroup.Group{{
			Targets: []model.LabelSet{{model.AddressLabel: model.LabelValue(address)}},
		}})
		return
	}
	http.NotFound(w, r)
}

// operatorBlock is the receiver configuration as the OpenTelemetry operator renders it for a collector with
// the target allocator enabled: the scrape configs are gone and only target_allocator is left.
func operatorBlock(ta *mockTargetAllocator, passthrough bool, extra map[string]any) map[string]any {
	raw := map[string]any{
		"passthrough": passthrough,
		"target_allocator": map[string]any{
			"endpoint":     ta.srv.URL,
			"interval":     "100ms",
			"collector_id": "collector-0",
			"http_sd_config": map[string]any{
				"refresh_interval": "100ms",
			},
		},
	}
	maps.Copy(raw, extra)
	return raw
}

func TestE2ETargetAllocator(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			tg := newTarget(t)
			ta := newMockTargetAllocator(t, map[string]string{"ta-job": tg.address()})
			sink := start(t, operatorBlock(ta, m.passthrough, nil))

			waitFor(t, sink, "up", nil)
			waitFor(t, sink, "temp", nil)
			assertShape(t, m, sink, "ta-job", tg.address())
			assert.Equal(t, []string{"collector-0"}, ta.seenCollectorIDs())
		})
	}
}

// Jobs from the target allocator and statically configured ones are scraped together.
func TestE2ETargetAllocatorWithStaticJob(t *testing.T) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			static, dynamic := newTarget(t), newTarget(t)
			ta := newMockTargetAllocator(t, map[string]string{"ta-job": dynamic.address()})
			sink := start(t, operatorBlock(ta, m.passthrough, map[string]any{"config": scrapeJob(static)}))

			for _, a := range []string{static.address(), dynamic.address()} {
				waitFor(t, sink, "temp", func(r row) bool { return r.dp["instance"] == a || r.resource["service.instance.id"] == a })
			}
			assertShape(t, m, sink, "e2e", static.address())
			assertShape(t, m, sink, "ta-job", dynamic.address())
		})
	}
}
