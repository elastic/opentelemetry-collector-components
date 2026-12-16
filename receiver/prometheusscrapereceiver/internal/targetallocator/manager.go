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

package targetallocator // import "github.com/elastic/opentelemetry-collector-components/receiver/prometheusscrapereceiver/internal/targetallocator"

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/goccy/go-yaml"
	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	promHTTP "github.com/prometheus/prometheus/discovery/http"
	"github.com/prometheus/prometheus/scrape"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
)

type Manager struct {
	settings             receiver.Settings
	shutdown             chan struct{}
	shutdownOnce         sync.Once
	cfg                  *Config
	promCfg              *promconfig.Config
	initialScrapeConfigs []*promconfig.ScrapeConfig
	scrapeManager        *scrape.Manager
	discoveryManager     *discovery.Manager
	wg                   sync.WaitGroup

	// shutdownCtx is cancelled on Shutdown, to abort in-flight periodic requests to the target allocator.
	shutdownCtx    context.Context
	cancelShutdown context.CancelFunc

	// configUpdateCount tracks how many times the config has changed, for
	// testing.
	configUpdateCount *atomic.Int64
	// configUpdated is signaled after each config update, for testing.
	configUpdated chan struct{}
}

func NewManager(set receiver.Settings, cfg *Config, promCfg *promconfig.Config) *Manager {
	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())
	return &Manager{
		shutdownCtx:          shutdownCtx,
		cancelShutdown:       cancelShutdown,
		shutdown:             make(chan struct{}),
		settings:             set,
		cfg:                  cfg,
		promCfg:              promCfg,
		initialScrapeConfigs: promCfg.ScrapeConfigs,
		configUpdateCount:    &atomic.Int64{},
		configUpdated:        make(chan struct{}, 10),
	}
}

func (m *Manager) Start(ctx context.Context, host component.Host, sm *scrape.Manager, dm *discovery.Manager) error {
	m.scrapeManager = sm
	m.discoveryManager = dm
	err := m.applyCfg(m.promCfg)
	if err != nil {
		m.settings.Logger.Error("Failed to apply new scrape configuration", zap.Error(err))
		return err
	}
	if m.cfg == nil {
		// the target allocator is disabled
		return nil
	}
	httpClient, err := m.cfg.ClientConfig.ToClient(ctx, host.GetExtensions(), m.settings.TelemetrySettings)
	if err != nil {
		m.settings.Logger.Error("Failed to create http client", zap.Error(err))
		return err
	}
	m.settings.Logger.Info("Starting target allocator discovery")

	operation := func() (uint64, error) {
		savedHash, opErr := m.sync(ctx, uint64(0), httpClient)
		if opErr != nil {
			if errors.Is(opErr, syscall.ECONNREFUSED) {
				return 0, backoff.RetryAfter(time.Second, opErr)
			}
			return 0, opErr
		}
		return savedHash, nil
	}
	// immediately sync jobs, not waiting for the first tick
	savedHash, err := backoff.Retry(ctx, operation, backoff.WithBackOff(backoff.NewExponentialBackOff()))
	if err != nil {
		return err
	}
	m.wg.Go(func() {
		targetAllocatorIntervalTicker := time.NewTicker(m.cfg.Interval)
		for {
			select {
			case <-targetAllocatorIntervalTicker.C:
				hash, newErr := m.sync(m.shutdownCtx, savedHash, httpClient)
				if newErr != nil {
					m.settings.Logger.Error(newErr.Error())
					continue
				}
				savedHash = hash
			case <-m.shutdown:
				targetAllocatorIntervalTicker.Stop()
				m.settings.Logger.Info("Stopping target allocator")
				return
			}
		}
	})
	return nil
}

// Shutdown stops the periodic synchronization with the target allocator and waits for it to finish.
// It is safe to call it more than once, and without having called Start.
func (m *Manager) Shutdown() {
	m.shutdownOnce.Do(func() {
		close(m.shutdown)
		m.cancelShutdown()
	})
	m.wg.Wait()
}

// sync requests the jobs from the target allocator and updates the scrape and discovery managers, if the response does not
// match the provided compareHash. The statically configured scrape configs are kept next to the retrieved jobs.
func (m *Manager) sync(ctx context.Context, compareHash uint64, httpClient *http.Client) (uint64, error) {
	m.settings.Logger.Debug("Syncing target allocator jobs")
	scrapeConfigsResponse, err := getScrapeConfigsResponse(ctx, httpClient, m.cfg.ClientConfig.Endpoint)
	if err != nil {
		m.settings.Logger.Error("Failed to retrieve job list", zap.Error(err))
		return 0, err
	}

	hash, err := getScrapeConfigHash(scrapeConfigsResponse)
	if err != nil {
		m.settings.Logger.Error("Failed to hash job list", zap.Error(err))
		return 0, err
	}
	if hash == compareHash {
		// no update needed
		return hash, nil
	}

	globalCfg := m.promCfg.GlobalConfig

	// Start from the statically configured scrape configs, the jobs from the target allocator are added to them.
	newConfigs := make([]*promconfig.ScrapeConfig, len(m.initialScrapeConfigs))
	copy(newConfigs, m.initialScrapeConfigs)

	// Job names have to be unique, or the Prometheus configuration is rejected as a whole. The statically
	// configured jobs take precedence over the ones of the target allocator.
	jobNames := make(map[string]struct{}, len(newConfigs)+len(scrapeConfigsResponse))
	for _, sc := range newConfigs {
		jobNames[sc.JobName] = struct{}{}
	}

	// Go through the jobs in order, so that the one that is kept among duplicates is always the same.
	for _, jobName := range slices.Sorted(maps.Keys(scrapeConfigsResponse)) {
		scrapeConfig := scrapeConfigsResponse[jobName]
		var httpSD promHTTP.SDConfig
		if m.cfg.HTTPSDConfig == nil {
			httpSD = promHTTP.SDConfig{}
		} else {
			httpSD = promHTTP.SDConfig(*m.cfg.HTTPSDConfig)
		}
		if httpSD.RefreshInterval == 0 {
			// e.g. an empty `http_sd_config: {}`; a zero interval would panic in the refresh ticker.
			httpSD.RefreshInterval = model.Duration(30 * time.Second)
		}
		// The target allocator decodes the job of the path with url.QueryUnescape, so it has to be encoded with
		// url.QueryEscape: url.PathEscape leaves a `+` as is, which would be read as a space.
		httpSD.URL = fmt.Sprintf("%s/jobs/%s/targets?collector_id=%s",
			m.cfg.ClientConfig.Endpoint, url.QueryEscape(jobName), url.QueryEscape(m.cfg.CollectorID))

		err = configureSDHTTPClientConfigFromTA(&httpSD, m.cfg)
		if err != nil {
			m.settings.Logger.Error("Failed to configure http client config", zap.Error(err))
			return 0, err
		}

		httpSD.HTTPClientConfig.FollowRedirects = false
		scrapeConfig.ServiceDiscoveryConfigs = discovery.Configs{
			&httpSD,
		}

		if m.cfg.HTTPScrapeConfig != nil {
			scrapeConfig.HTTPClientConfig = commonconfig.HTTPClientConfig(*m.cfg.HTTPScrapeConfig)
		}

		if scrapeConfig.ScrapeFallbackProtocol == "" {
			scrapeConfig.ScrapeFallbackProtocol = promconfig.PrometheusText0_0_4
		}

		// Validate the scrape config and also fill in the defaults from the global config as needed.
		// A job that is not valid is skipped, so that it doesn't stop the others from being scraped.
		err = scrapeConfig.Validate(globalCfg)
		if err != nil {
			m.settings.Logger.Error("Skipping scrape job from the target allocator: invalid scrape configuration",
				zap.String("jobName", jobName), zap.Error(err))
			continue
		}

		// Custom bucket native histograms can't be represented by this receiver, so statically configured
		// jobs are rejected when the configuration is validated. A job coming from the target allocator can
		// only be noticed here: skip it, so that a single job doesn't stop the others from being scraped.
		if scrapeConfig.ConvertClassicHistogramsToNHCBEnabled() {
			m.settings.Logger.Error("Skipping scrape job from the target allocator: convert_classic_histograms_to_nhcb is not supported",
				zap.String("jobName", jobName))
			continue
		}

		if _, ok := jobNames[scrapeConfig.JobName]; ok {
			m.settings.Logger.Error("Skipping scrape job from the target allocator: a job with the same name already exists",
				zap.String("jobName", scrapeConfig.JobName))
			continue
		}
		jobNames[scrapeConfig.JobName] = struct{}{}

		newConfigs = append(newConfigs, scrapeConfig)
	}

	m.promCfg.ScrapeConfigs = newConfigs
	if err = m.applyCfg(m.promCfg); err != nil {
		m.settings.Logger.Error("Failed to apply new scrape configuration", zap.Error(err))
		return 0, err
	}

	if m.configUpdateCount != nil {
		m.configUpdateCount.Add(1)
		select {
		case m.configUpdated <- struct{}{}:
		default:
		}
	}
	return hash, nil
}

func (m *Manager) applyCfg(cfg *promconfig.Config) error {
	scrapeConfigs, err := cfg.GetScrapeConfigs()
	if err != nil {
		return fmt.Errorf("could not get scrape configs: %w", err)
	}

	if err := m.scrapeManager.ApplyConfig(cfg); err != nil {
		return err
	}

	discoveryCfg := make(map[string]discovery.Configs)
	for _, scrapeConfig := range scrapeConfigs {
		discoveryCfg[scrapeConfig.JobName] = scrapeConfig.ServiceDiscoveryConfigs
		m.settings.Logger.Info("Scrape job added", zap.String("jobName", scrapeConfig.JobName))
	}
	return m.discoveryManager.ApplyConfig(discoveryCfg)
}

func getScrapeConfigsResponse(ctx context.Context, httpClient *http.Client, baseURL string) (map[string]*promconfig.ScrapeConfig, error) {
	scrapeConfigsURL := baseURL + "/scrape_configs"
	_, err := url.Parse(scrapeConfigsURL) // check if valid
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, scrapeConfigsURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("unexpected status %q from target allocator at %s", resp.Status, scrapeConfigsURL)
		// A 4xx other than 429 will not succeed by waiting, unlike 5xx and 429.
		if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusTooManyRequests {
			return nil, backoff.Permanent(err)
		}
		return nil, err
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	jobToScrapeConfig := map[string]*promconfig.ScrapeConfig{}
	envReplacedBody := instantiateShard(body, os.LookupEnv)
	err = yaml.Unmarshal(envReplacedBody, &jobToScrapeConfig)
	if err != nil {
		return nil, backoff.Permanent(err)
	}
	// A null job, e.g. `{"job": null}`, is valid YAML but can't be used as a scrape config.
	for jobName, scrapeConfig := range jobToScrapeConfig {
		if scrapeConfig == nil {
			return nil, backoff.Permanent(fmt.Errorf("target allocator returned an empty scrape config for job %q", jobName))
		}
	}
	return jobToScrapeConfig, nil
}

// instantiateShard inserts the SHARD environment variable in the returned configuration
func instantiateShard(body []byte, lookup func(string) (string, bool)) []byte {
	shard, ok := lookup("SHARD")

	if !ok {
		shard = "0"
	}
	return bytes.ReplaceAll(body, []byte("$(SHARD)"), []byte(shard))
}

// Calculate a hash for a scrape config map.
// This is done by marshaling to YAML because it's the most straightforward and doesn't run into problems with unexported fields.
func getScrapeConfigHash(jobToScrapeConfig map[string]*promconfig.ScrapeConfig) (uint64, error) {
	var err error
	hash := fnv.New64()
	yamlEncoder := yaml.NewEncoder(hash)

	jobKeys := make([]string, 0, len(jobToScrapeConfig))
	for jobName := range jobToScrapeConfig {
		jobKeys = append(jobKeys, jobName)
	}
	sort.Strings(jobKeys)

	for _, jobName := range jobKeys {
		_, err = hash.Write([]byte(jobName))
		if err != nil {
			return 0, err
		}
		err = yamlEncoder.Encode(jobToScrapeConfig[jobName])
		if err != nil {
			return 0, err
		}
		// YAML encoding redacts secrets, so include their values explicitly to detect credential rotations.
		if err = hashSecrets(hash, reflect.ValueOf(jobToScrapeConfig[jobName])); err != nil {
			return 0, err
		}
	}
	_ = yamlEncoder.Close()
	return hash.Sum64(), err
}

var secretType = reflect.TypeFor[commonconfig.Secret]()

// hashSecrets writes the values of all the prometheus secrets reachable from v to w.
// Secrets are redacted by the YAML encoder so they have to be hashed separately.
func hashSecrets(w io.Writer, v reflect.Value) error {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return nil
		}
		return hashSecrets(w, v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			if !v.Type().Field(i).IsExported() {
				continue
			}
			if err := hashSecrets(w, v.Field(i)); err != nil {
				return err
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			if err := hashSecrets(w, v.Index(i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		keys := v.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j]) })
		for _, k := range keys {
			if err := hashSecrets(w, v.MapIndex(k)); err != nil {
				return err
			}
		}
	case reflect.String:
		if v.Type() == secretType {
			_, err := w.Write([]byte(v.String()))
			return err
		}
	}
	return nil
}
