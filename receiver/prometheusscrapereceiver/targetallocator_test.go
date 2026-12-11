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

package prometheusscrapereceiver

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// mockTargetAllocator serves what the OpenTelemetry target allocator serves to a collector: the scrape
// configs of the jobs on /scrape_configs, and the targets of every job on /jobs/<job>/targets.
type mockTargetAllocator struct {
	srv *httptest.Server

	mu           sync.Mutex
	jobs         map[string]map[string]any // job name -> extra scrape config fields
	targets      map[string]string         // job name -> address of its only target
	collectorIDs map[string]struct{}       // collector_id values the targets were requested with
}

func newMockTargetAllocator(t *testing.T) *mockTargetAllocator {
	t.Helper()
	ta := &mockTargetAllocator{
		jobs:         map[string]map[string]any{},
		targets:      map[string]string{},
		collectorIDs: map[string]struct{}{},
	}
	ta.srv = httptest.NewServer(ta)
	t.Cleanup(ta.srv.Close)
	return ta
}

// setJob adds or replaces a job, with the given target and extra scrape config fields.
func (ta *mockTargetAllocator) setJob(name string, tg *target, extra map[string]any) {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	ta.jobs[name] = extra
	ta.targets[name] = strings.TrimPrefix(tg.srv.URL, "http://")
}

func (ta *mockTargetAllocator) removeJob(name string) {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	delete(ta.jobs, name)
	delete(ta.targets, name)
}

func (ta *mockTargetAllocator) seenCollectorIDs() []string {
	ta.mu.Lock()
	defer ta.mu.Unlock()
	ids := make([]string, 0, len(ta.collectorIDs))
	for id := range ta.collectorIDs {
		ids = append(ids, id)
	}
	return ids
}

func (ta *mockTargetAllocator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ta.mu.Lock()
	defer ta.mu.Unlock()

	if r.URL.Path == "/scrape_configs" {
		out := make(map[string]any, len(ta.jobs))
		for name, extra := range ta.jobs {
			job := map[string]any{"job_name": name, "scrape_interval": "100ms", "scrape_timeout": "90ms"}
			maps.Copy(job, extra)
			out[name] = job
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
		name := strings.TrimSuffix(rest, "/targets")
		address, found := ta.targets[name]
		if !found {
			http.NotFound(w, r)
			return
		}
		ta.collectorIDs[r.URL.Query().Get("collector_id")] = struct{}{}
		groups := []*targetgroup.Group{{
			Targets: []model.LabelSet{{model.AddressLabel: model.LabelValue(address)}},
		}}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(groups)
		return
	}
	http.NotFound(w, r)
}

// taConfig returns a receiver configuration that uses the mock target allocator, with a short
// synchronization interval. promCfg is the optional content of `config`.
func taConfig(t *testing.T, ta *mockTargetAllocator, promCfg map[string]any) *Config {
	t.Helper()
	conf := map[string]any{
		"target_allocator": map[string]any{
			"endpoint":     ta.srv.URL,
			"interval":     "100ms",
			"collector_id": "collector-0",
			"http_sd_config": map[string]any{
				"refresh_interval": "100ms",
			},
		},
	}
	if promCfg != nil {
		conf["config"] = promCfg
	}
	cfg := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(conf).Unmarshal(cfg))
	require.NoError(t, confmap.Validate(cfg))
	return cfg
}

func startReceiver(t *testing.T, settings receiver.Settings, cfg *Config) *consumertest.MetricsSink {
	t.Helper()
	sink := new(consumertest.MetricsSink)
	r, err := createMetricsReceiver(context.Background(), settings, cfg, sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	t.Cleanup(func() { require.NoError(t, r.Shutdown(context.Background())) })
	return sink
}

// upSeen reports whether the `up` series of the given job has been received.
func upSeen(sink *consumertest.MetricsSink, job string) bool {
	_, ok := find(samples(sink), "up", map[string]string{"job": job})
	return ok
}

func TestTargetAllocatorOnly(t *testing.T) {
	tg := newTarget(t, "text/plain; version=0.0.4", textFixture)
	ta := newMockTargetAllocator(t)
	ta.setJob("ta-job", tg, nil)

	// No scrape_configs at all: the jobs only come from the target allocator.
	sink := startReceiver(t, receivertest.NewNopSettings(typ), taConfig(t, ta, nil))
	require.Eventually(t, func() bool { return upSeen(sink, "ta-job") }, 10*time.Second, 50*time.Millisecond)

	ss := samples(sink)
	instance := strings.TrimPrefix(tg.srv.URL, "http://")
	job := map[string]string{"job": "ta-job", "instance": instance}

	// The data has the same Prometheus native shape as for statically configured jobs.
	assert.Equal(t, pmetric.MetricTypeSum, requireFound(t, ss, "http_requests_total", map[string]string{"code": "200"}).typ)
	assert.Equal(t, pmetric.MetricTypeGauge, requireFound(t, ss, "temp", job).typ)
	requireFound(t, ss, "lat_bucket", map[string]string{"le": "1.0", "job": "ta-job"})
	requireFound(t, ss, "target_info", map[string]string{"service_name": "svc"})
	assert.InDelta(t, 1, requireFound(t, ss, "up", job).val, 0)
	for _, md := range sink.AllMetrics() {
		for i := range md.ResourceMetrics().Len() {
			assert.Zero(t, md.ResourceMetrics().At(i).Resource().Attributes().Len())
		}
	}

	// The targets are requested for this collector.
	assert.Equal(t, []string{"collector-0"}, ta.seenCollectorIDs())
}

func TestTargetAllocatorWithStaticJobs(t *testing.T) {
	staticTarget := newTarget(t, "text/plain; version=0.0.4", textFixture)
	taTarget := newTarget(t, "text/plain; version=0.0.4", textFixture)
	ta := newMockTargetAllocator(t)
	ta.setJob("ta-job", taTarget, nil)

	cfg := taConfig(t, ta, map[string]any{
		"global": map[string]any{"external_labels": map[string]any{"cluster": "test"}},
		"scrape_configs": []any{map[string]any{
			"job_name":        "static-job",
			"scrape_interval": "100ms",
			"scrape_timeout":  "90ms",
			"static_configs": []any{map[string]any{
				"targets": []any{strings.TrimPrefix(staticTarget.srv.URL, "http://")},
				"labels":  map[string]any{"team": "obs"},
			}},
		}},
	})
	sink := startReceiver(t, receivertest.NewNopSettings(typ), cfg)

	// The jobs from the target allocator are scraped next to the statically configured ones.
	require.Eventually(t, func() bool { return upSeen(sink, "static-job") && upSeen(sink, "ta-job") }, 10*time.Second, 50*time.Millisecond)

	ss := samples(sink)
	// The static target keeps its labels, and the global configuration applies to both kinds of jobs.
	requireFound(t, ss, "up", map[string]string{"job": "static-job", "team": "obs", "cluster": "test"})
	requireFound(t, ss, "up", map[string]string{"job": "ta-job", "cluster": "test"})

	// The configuration of the receiver is not modified by the jobs of the target allocator.
	assert.Len(t, cfg.PrometheusConfig.ScrapeConfigs, 1)
	assert.Equal(t, "static-job", cfg.PrometheusConfig.ScrapeConfigs[0].JobName)
}

func TestTargetAllocatorJobsAreUpdated(t *testing.T) {
	first := newTarget(t, "text/plain; version=0.0.4", textFixture)
	second := newTarget(t, "text/plain; version=0.0.4", textFixture)
	ta := newMockTargetAllocator(t)
	ta.setJob("first", first, nil)

	sink := startReceiver(t, receivertest.NewNopSettings(typ), taConfig(t, ta, nil))
	require.Eventually(t, func() bool { return upSeen(sink, "first") }, 10*time.Second, 50*time.Millisecond)
	assert.False(t, upSeen(sink, "second"))

	// The target allocator replaces the job by another one: the new job gets scraped...
	ta.removeJob("first")
	ta.setJob("second", second, nil)
	require.Eventually(t, func() bool { return upSeen(sink, "second") }, 10*time.Second, 50*time.Millisecond)

	// ...and the removed one is not scraped anymore.
	require.Eventually(t, func() bool {
		before := first.scrape.Load()
		time.Sleep(500 * time.Millisecond)
		return first.scrape.Load() == before
	}, 20*time.Second, 100*time.Millisecond, "the removed job is still being scraped")
}

func TestTargetAllocatorSkipsUnsupportedJob(t *testing.T) {
	supported := newTarget(t, "text/plain; version=0.0.4", textFixture)
	unsupported := newTarget(t, "text/plain; version=0.0.4", textFixture)
	ta := newMockTargetAllocator(t)
	ta.setJob("supported", supported, nil)
	// Custom bucket native histograms can't be represented, so a job that converts to them is not supported.
	ta.setJob("nhcb", unsupported, map[string]any{"convert_classic_histograms_to_nhcb": true})

	core, logs := observer.New(zapcore.ErrorLevel)
	settings := receivertest.NewNopSettings(typ)
	settings.Logger = zap.New(core)

	sink := startReceiver(t, settings, taConfig(t, ta, nil))
	require.Eventually(t, func() bool { return upSeen(sink, "supported") }, 10*time.Second, 50*time.Millisecond)

	// One unsupported job doesn't stop the other jobs, it is reported instead.
	assert.False(t, upSeen(sink, "nhcb"))
	assert.Zero(t, unsupported.scrape.Load())
	require.Eventually(t, func() bool {
		return logs.FilterMessageSnippet("convert_classic_histograms_to_nhcb is not supported").FilterField(zap.String("jobName", "nhcb")).Len() > 0
	}, 10*time.Second, 50*time.Millisecond)
}

func TestTargetAllocatorUnreachableHonorsStartContext(t *testing.T) {
	// A server that was closed: connections to it are refused, as when the target allocator isn't up yet.
	closed := httptest.NewServer(http.NotFoundHandler())
	endpoint := closed.URL
	closed.Close()

	cfg := createDefaultConfig().(*Config)
	require.NoError(t, confmap.NewFromStringMap(map[string]any{
		"target_allocator": map[string]any{"endpoint": endpoint, "interval": "100ms", "collector_id": "collector-0"},
	}).Unmarshal(cfg))
	require.NoError(t, confmap.Validate(cfg))

	r, err := createMetricsReceiver(context.Background(), receivertest.NewNopSettings(typ), cfg, new(consumertest.MetricsSink))
	require.NoError(t, err)

	// Start retries while the target allocator is unreachable, until its context is done.
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	require.Error(t, r.Start(ctx, componenttest.NewNopHost()))

	// Shutting down a receiver that failed to start is safe.
	require.NoError(t, r.Shutdown(context.Background()))
}

func TestTargetAllocatorShutdownStopsSynchronization(t *testing.T) {
	tg := newTarget(t, "text/plain; version=0.0.4", textFixture)
	ta := newMockTargetAllocator(t)
	ta.setJob("ta-job", tg, nil)

	sink := new(consumertest.MetricsSink)
	r, err := createMetricsReceiver(context.Background(), receivertest.NewNopSettings(typ), taConfig(t, ta, nil), sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))
	require.Eventually(t, func() bool { return upSeen(sink, "ta-job") }, 10*time.Second, 50*time.Millisecond)
	require.NoError(t, r.Shutdown(context.Background()))

	// Nothing keeps scraping after the shutdown, and a new job of the target allocator is not picked up.
	other := newTarget(t, "text/plain; version=0.0.4", textFixture)
	ta.setJob("late-job", other, nil)
	time.Sleep(500 * time.Millisecond)
	assert.Zero(t, other.scrape.Load())
	before := tg.scrape.Load()
	time.Sleep(500 * time.Millisecond)
	assert.Equal(t, before, tg.scrape.Load())
}

func TestDefaultConfigTargetAllocatorDisabled(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	// The target allocator is only used when it is configured.
	assert.False(t, cfg.TargetAllocator.HasValue())
	require.NotNil(t, cfg.PrometheusConfig)
	assert.False(t, cfg.PrometheusConfig.ContainsScrapeConfigs())
	// Neither scrape configs nor a target allocator is an invalid configuration.
	assert.ErrorContains(t, confmap.Validate(cfg), "no Prometheus scrape_configs")
}
