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

// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// This file is adapted from the OpenTelemetry Collector Contrib prometheusreceiver
// (receiver/prometheusreceiver/internal/targetallocator), version v0.166.0.

package targetallocator

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/prometheus/client_golang/prometheus"
	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/promslog"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	promHTTP "github.com/prometheus/prometheus/discovery/http"
	"github.com/prometheus/prometheus/scrape"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver/internal/metadata"
)

func TestNewManager(t *testing.T) {
	cfg := &Config{
		Interval:    30 * time.Second,
		CollectorID: "test-collector",
	}
	promCfg := &promconfig.Config{
		ScrapeConfigs: []*promconfig.ScrapeConfig{
			{JobName: "test-job"},
		},
	}

	manager := NewManager(receivertest.NewNopSettings(metadata.Type), cfg, promCfg)

	assert.NotNil(t, manager)
	assert.Equal(t, cfg, manager.cfg)
	assert.Equal(t, promCfg, manager.promCfg)
	assert.NotNil(t, manager.shutdown)
	assert.NotNil(t, manager.configUpdateCount)
	assert.Len(t, manager.initialScrapeConfigs, 1)
}

func TestManagerShutdown(t *testing.T) {
	// Create a mock target allocator server
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if r.URL.Path == "/scrape_configs" {
			_, _ = w.Write([]byte("{}"))
		}
	}))
	defer server.Close()

	cfg := &Config{
		Interval:    100 * time.Millisecond,
		CollectorID: "test-collector",
	}
	cfg.ClientConfig.Endpoint = server.URL
	promCfg, err := promconfig.Load("", nil)
	require.NoError(t, err)

	// Create a logger with observer to capture logs
	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.Logger = logger

	manager := NewManager(settings, cfg, promCfg)

	// Start the manager so the goroutine is running
	ctx := t.Context()

	// Initialize Prometheus managers using the same pattern as manager_test.go
	promLogger := promslog.NewNopLogger()
	reg := prometheus.NewRegistry()
	sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
	require.NoError(t, err)
	discoveryManager := discovery.NewManager(ctx, promLogger, reg, sdMetrics)
	require.NotNil(t, discoveryManager)

	store := teststorage.New(t)
	scrapeManager, err := scrape.NewManager(&scrape.Options{}, promLogger, nil, nil, store, reg)
	require.NoError(t, err)
	defer scrapeManager.Stop()

	err = manager.Start(ctx, componenttest.NewNopHost(), scrapeManager, discoveryManager)
	require.NoError(t, err)

	// Shutdown the manager. This blocks until the goroutine exits,
	// which logs "Stopping target allocator" before returning.
	manager.Shutdown()

	logEntries := logs.FilterMessage("Stopping target allocator")
	require.Positive(t, logEntries.Len(), "expected shutdown log message")
}

func TestInstantiateShard(t *testing.T) {
	tests := []struct {
		name     string
		input    []byte
		envVar   string
		expected []byte
		setEnv   bool
	}{
		{
			name:     "shard environment variable set",
			input:    []byte("replica-$(SHARD)"),
			envVar:   "5",
			expected: []byte("replica-5"),
			setEnv:   true,
		},
		{
			name:     "shard environment variable not set",
			input:    []byte("replica-$(SHARD)"),
			expected: []byte("replica-0"),
			setEnv:   false,
		},
		{
			name:     "multiple shard placeholders",
			input:    []byte("job-$(SHARD)-replica-$(SHARD)"),
			envVar:   "3",
			expected: []byte("job-3-replica-3"),
			setEnv:   true,
		},
		{
			name:     "no shard placeholder",
			input:    []byte("static-config"),
			expected: []byte("static-config"),
			setEnv:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var lookup func(string) (string, bool)
			if tt.setEnv {
				lookup = func(_ string) (string, bool) {
					return tt.envVar, true
				}
			} else {
				lookup = func(_ string) (string, bool) {
					return "", false
				}
			}

			result := instantiateShard(tt.input, lookup)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestGetScrapeConfigsResponse_InvalidURL(t *testing.T) {
	httpClient := &http.Client{}
	invalidURL := "://invalid-url"

	_, err := getScrapeConfigsResponse(t.Context(), httpClient, invalidURL)
	assert.Error(t, err)
}

func TestGetScrapeConfigsResponse_HTTPError(t *testing.T) {
	// Create a test server that returns an error
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	httpClient := &http.Client{}

	config, err := getScrapeConfigsResponse(t.Context(), httpClient, server.URL)
	// An unsuccessful status must not be treated as an empty job list.
	assert.Error(t, err)
	assert.Empty(t, config)
}

func TestGetScrapeConfigsResponse_Retriable(t *testing.T) {
	for _, tc := range []struct {
		name      string
		code      int
		body      string
		permanent bool
	}{
		{name: "500", code: http.StatusInternalServerError},
		{name: "503", code: http.StatusServiceUnavailable},
		{name: "429", code: http.StatusTooManyRequests},
		{name: "404", code: http.StatusNotFound, permanent: true},
		{name: "401", code: http.StatusUnauthorized, permanent: true},
		{name: "invalid yaml", code: http.StatusOK, body: "invalid: yaml: content: [[[", permanent: true},
		{name: "null job", code: http.StatusOK, body: "job: null\n", permanent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()

			_, err := getScrapeConfigsResponse(t.Context(), server.Client(), server.URL)
			require.Error(t, err)
			// Only what can't succeed by waiting stops the retries: connection errors, 5xx and 429 are retried.
			assert.Equal(t, tc.permanent, errors.Is(err, backoff.ErrPermanent))
		})
	}
}

func TestGetScrapeConfigsResponse_InvalidYAML(t *testing.T) {
	// Create a test server that returns invalid YAML
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("invalid: yaml: content: [[["))
	}))
	defer server.Close()

	httpClient := &http.Client{}

	_, err := getScrapeConfigsResponse(t.Context(), httpClient, server.URL)
	assert.Error(t, err)
}

// newTestManagers returns Prometheus scrape and discovery managers to apply configurations to.
func newTestManagers(t *testing.T) (*scrape.Manager, *discovery.Manager) {
	t.Helper()
	promLogger := promslog.NewNopLogger()
	reg := prometheus.NewRegistry()
	sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
	require.NoError(t, err)
	discoveryManager := discovery.NewManager(t.Context(), promLogger, reg, sdMetrics)
	require.NotNil(t, discoveryManager)
	scrapeManager, err := scrape.NewManager(&scrape.Options{}, promLogger, nil, nil, teststorage.New(t), reg)
	require.NoError(t, err)
	t.Cleanup(scrapeManager.Stop)
	return scrapeManager, discoveryManager
}

func TestManagerShutdownIsIdempotent(t *testing.T) {
	manager := NewManager(receivertest.NewNopSettings(metadata.Type), nil, &promconfig.Config{})

	// Shutting down a manager that was never started, and shutting it down again, doesn't block or panic.
	manager.Shutdown()
	manager.Shutdown()
}

func TestManagerStartWithoutTargetAllocator(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.Logger = zap.New(core)

	promCfg, err := promconfig.Load(`
scrape_configs:
  - job_name: static-job
    static_configs:
      - targets: ["localhost:9100"]
`, nil)
	require.NoError(t, err)

	// Without a target allocator configuration, only the configured jobs are applied.
	manager := NewManager(settings, nil, promCfg)
	scrapeManager, discoveryManager := newTestManagers(t)
	require.NoError(t, manager.Start(t.Context(), componenttest.NewNopHost(), scrapeManager, discoveryManager))
	manager.Shutdown()

	added := logs.FilterMessage("Scrape job added")
	require.Equal(t, 1, added.Len())
	assert.Equal(t, "static-job", added.All()[0].ContextMap()["jobName"])
	assert.Zero(t, logs.FilterMessage("Starting target allocator discovery").Len())
	assert.Equal(t, int64(0), manager.configUpdateCount.Load())
}

func TestManagerSyncSkipsUnsupportedJob(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/scrape_configs" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`
supported:
  job_name: supported
nhcb:
  job_name: nhcb
  convert_classic_histograms_to_nhcb: true
`))
	}))
	defer server.Close()

	core, logs := observer.New(zapcore.ErrorLevel)
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.Logger = zap.New(core)

	cfg := &Config{Interval: 30 * time.Second, CollectorID: "test-collector"}
	cfg.ClientConfig.Endpoint = server.URL
	promCfg, err := promconfig.Load("", nil)
	require.NoError(t, err)

	manager := NewManager(settings, cfg, promCfg)
	manager.scrapeManager, manager.discoveryManager = newTestManagers(t)

	// The job that can't be supported is skipped, without failing the synchronization of the others.
	_, err = manager.sync(t.Context(), 0, server.Client())
	require.NoError(t, err)

	require.Len(t, promCfg.ScrapeConfigs, 1)
	assert.Equal(t, "supported", promCfg.ScrapeConfigs[0].JobName)
	require.Equal(t, 1, logs.Len())
	assert.Contains(t, logs.All()[0].Message, "convert_classic_histograms_to_nhcb is not supported")
	assert.Equal(t, "nhcb", logs.All()[0].ContextMap()["jobName"])
}

func TestManagerSyncKeepsConfiguredJobs(t *testing.T) {
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/scrape_configs" {
			http.NotFound(w, r)
			return
		}
		calls++
		if calls == 1 {
			_, _ = w.Write([]byte("job-a:\n  job_name: job-a\n"))
			return
		}
		_, _ = w.Write([]byte("job-b:\n  job_name: job-b\n"))
	}))
	defer server.Close()

	cfg := &Config{Interval: 30 * time.Second, CollectorID: "test-collector"}
	cfg.ClientConfig.Endpoint = server.URL
	promCfg, err := promconfig.Load(`
scrape_configs:
  - job_name: static-job
    static_configs:
      - targets: ["localhost:9100"]
`, nil)
	require.NoError(t, err)

	manager := NewManager(receivertest.NewNopSettings(metadata.Type), cfg, promCfg)
	manager.scrapeManager, manager.discoveryManager = newTestManagers(t)

	jobNames := func() []string {
		names := make([]string, 0, len(promCfg.ScrapeConfigs))
		for _, sc := range promCfg.ScrapeConfigs {
			names = append(names, sc.JobName)
		}
		return names
	}

	hash, err := manager.sync(t.Context(), 0, server.Client())
	require.NoError(t, err)
	assert.Equal(t, []string{"static-job", "job-a"}, jobNames())

	// The jobs of the previous response are replaced, not accumulated, and the configured ones stay.
	_, err = manager.sync(t.Context(), hash, server.Client())
	require.NoError(t, err)
	assert.Equal(t, []string{"static-job", "job-b"}, jobNames())
	assert.Equal(t, int64(2), manager.configUpdateCount.Load())

	// An unchanged response doesn't update the configuration again.
	hash, err = manager.sync(t.Context(), 0, server.Client()) // third call returns job-b again
	require.NoError(t, err)
	before := manager.configUpdateCount.Load()
	_, err = manager.sync(t.Context(), hash, server.Client())
	require.NoError(t, err)
	assert.Equal(t, before, manager.configUpdateCount.Load())
}

func TestGetScrapeConfigHash_SecretRotation(t *testing.T) {
	mk := func(password string) map[string]*promconfig.ScrapeConfig {
		return map[string]*promconfig.ScrapeConfig{
			"job": {
				JobName: "job",
				HTTPClientConfig: commonconfig.HTTPClientConfig{
					BasicAuth: &commonconfig.BasicAuth{Username: "u", Password: commonconfig.Secret(password)},
				},
			},
		}
	}
	h1, err := getScrapeConfigHash(mk("a"))
	require.NoError(t, err)
	h2, err := getScrapeConfigHash(mk("b"))
	require.NoError(t, err)
	h3, err := getScrapeConfigHash(mk("a"))
	require.NoError(t, err)
	assert.NotEqual(t, h1, h2)
	assert.Equal(t, h1, h3)
}

func TestGetScrapeConfigsResponse_NullJob(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("job: null\n"))
	}))
	defer server.Close()

	_, err := getScrapeConfigsResponse(t.Context(), server.Client(), server.URL)
	require.ErrorContains(t, err, `empty scrape config for job "job"`)
}

func TestManagerSyncEscapesJobAndCollectorID(t *testing.T) {
	for _, tc := range []struct{ job, wantJob string }{
		{job: "node exporter", wantJob: "node+exporter"},
		{job: "api+canary", wantJob: "api%2Bcanary"},
	} {
		t.Run(tc.job, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(tc.job + ":\n  job_name: " + tc.job + "\n"))
			}))
			defer server.Close()

			cfg := &Config{Interval: 30 * time.Second, CollectorID: "pool+blue"}
			cfg.ClientConfig.Endpoint = server.URL
			promCfg, err := promconfig.Load("", nil)
			require.NoError(t, err)

			manager := NewManager(receivertest.NewNopSettings(metadata.Type), cfg, promCfg)
			manager.scrapeManager, manager.discoveryManager = newTestManagers(t)
			_, err = manager.sync(t.Context(), 0, server.Client())
			require.NoError(t, err)

			require.Len(t, promCfg.ScrapeConfigs, 1)
			sd, ok := promCfg.ScrapeConfigs[0].ServiceDiscoveryConfigs[0].(*promHTTP.SDConfig)
			require.True(t, ok)
			// A + is %2B in a query value, and the target allocator decodes the job like one.
			assert.Equal(t, server.URL+"/jobs/"+tc.wantJob+"/targets?collector_id=pool%2Bblue", sd.URL)

			// The round trip gives back the job and the collector ID.
			u, err := url.Parse(sd.URL)
			require.NoError(t, err)
			decoded, err := url.QueryUnescape(strings.TrimSuffix(strings.TrimPrefix(u.EscapedPath(), "/jobs/"), "/targets"))
			require.NoError(t, err)
			assert.Equal(t, tc.job, decoded)
			assert.Equal(t, "pool+blue", u.Query().Get("collector_id"))
		})
	}
}

func TestManagerSyncSkipsInvalidJob(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`
good:
  job_name: good
bad:
  job_name: bad
  scrape_interval: 10s
  scrape_timeout: 1m
`))
	}))
	defer server.Close()

	core, logs := observer.New(zapcore.ErrorLevel)
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.Logger = zap.New(core)

	cfg := &Config{Interval: 30 * time.Second, CollectorID: "test-collector"}
	cfg.ClientConfig.Endpoint = server.URL
	promCfg, err := promconfig.Load("", nil)
	require.NoError(t, err)

	manager := NewManager(settings, cfg, promCfg)
	manager.scrapeManager, manager.discoveryManager = newTestManagers(t)

	// The job that is not valid is skipped, without failing the synchronization of the others.
	_, err = manager.sync(t.Context(), 0, server.Client())
	require.NoError(t, err)

	require.Len(t, promCfg.ScrapeConfigs, 1)
	assert.Equal(t, "good", promCfg.ScrapeConfigs[0].JobName)
	skipped := logs.FilterMessageSnippet("invalid scrape configuration")
	require.Equal(t, 1, skipped.Len())
	assert.Equal(t, "bad", skipped.All()[0].ContextMap()["jobName"])
}

func TestManagerSyncSkipsDuplicateJobName(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// "static" has the name of a configured job, and "a" and "b" have the same job_name.
		_, _ = w.Write([]byte(`
static:
  job_name: static
a:
  job_name: same
b:
  job_name: same
`))
	}))
	defer server.Close()

	core, logs := observer.New(zapcore.ErrorLevel)
	settings := receivertest.NewNopSettings(metadata.Type)
	settings.Logger = zap.New(core)

	cfg := &Config{Interval: 30 * time.Second, CollectorID: "test-collector"}
	cfg.ClientConfig.Endpoint = server.URL
	promCfg, err := promconfig.Load(`
scrape_configs:
  - job_name: static
    static_configs:
      - targets: ["localhost:9100"]
`, nil)
	require.NoError(t, err)

	manager := NewManager(settings, cfg, promCfg)
	manager.scrapeManager, manager.discoveryManager = newTestManagers(t)

	// The duplicates don't block the synchronization: the configured job is kept, and so is one of the other two.
	_, err = manager.sync(t.Context(), 0, server.Client())
	require.NoError(t, err)

	require.Len(t, promCfg.ScrapeConfigs, 2)
	assert.Equal(t, "static", promCfg.ScrapeConfigs[0].JobName)
	assert.NotEmpty(t, promCfg.ScrapeConfigs[0].ServiceDiscoveryConfigs[0], "the configured job was replaced")
	_, isStatic := promCfg.ScrapeConfigs[0].ServiceDiscoveryConfigs[0].(discovery.StaticConfig)
	assert.True(t, isStatic, "the configured job was replaced by the one of the target allocator")
	assert.Equal(t, "same", promCfg.ScrapeConfigs[1].JobName)
	assert.Equal(t, 2, logs.FilterMessageSnippet("a job with the same name already exists").Len())
}

func TestManagerStartFailsFastOnClientError(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	cfg := &Config{Interval: 30 * time.Second, CollectorID: "test-collector"}
	cfg.ClientConfig.Endpoint = server.URL
	promCfg, err := promconfig.Load("", nil)
	require.NoError(t, err)

	manager := NewManager(receivertest.NewNopSettings(metadata.Type), cfg, promCfg)
	scrapeManager, discoveryManager := newTestManagers(t)

	// A wrong endpoint, for example, can't be fixed by waiting, so Start doesn't retry for minutes.
	start := time.Now()
	err = manager.Start(t.Context(), componenttest.NewNopHost(), scrapeManager, discoveryManager)
	require.ErrorContains(t, err, "404")
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, int64(1), requests.Load())
}
