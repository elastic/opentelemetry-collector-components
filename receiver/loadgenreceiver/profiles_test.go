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

package loadgenreceiver // import "github.com/elastic/opentelemetry-collector-components/receiver/loadgenreceiver"

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
)

func TestProfilesGenerator_doneCh(t *testing.T) {
	const maxReplay = 2
	for _, concurrency := range []int{1, 2} {
		t.Run(fmt.Sprintf("concurrency=%d", concurrency), func(t *testing.T) {
			doneCh := make(chan Stats)
			sink := &consumertest.ProfilesSink{}
			cfg := createDefaultReceiverConfig(nil, nil, nil, doneCh)
			cfg.(*Config).Profiles.MaxReplay = maxReplay
			cfg.(*Config).Concurrency = concurrency
			r, _ := createProfilesReceiver(context.Background(), receiver.Settings{
				ID: component.ID{},
				TelemetrySettings: component.TelemetrySettings{
					Logger: zap.NewNop(),
				},
				BuildInfo: component.BuildInfo{},
			}, cfg, sink)
			err := r.Start(context.Background(), componenttest.NewNopHost())
			assert.NoError(t, err)
			defer func() {
				assert.NoError(t, r.Shutdown(context.Background()))
			}()
			stats := <-doneCh
			want := maxReplay * bytes.Count(demoProfiles, []byte("\n"))
			assert.Equal(t, want, stats.Requests)
			assert.Equal(t, want, len(sink.AllProfiles()))
			assert.Equal(t, sink.SampleCount(), stats.Samples)
		})
	}
}

func TestProfilesGenerator_MaxBufferSizeAttr(t *testing.T) {
	dummyData := `{"resourceProfiles":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"my.service"}}]},"scopeProfiles":[{"scope":{},"profiles":[{"sampleType":{},"samples":[{"values":["4"]}],"timeUnixNano":"1727784000000000000","durationNano":"1000000000","periodType":{},"profileId":"0102030405060708090a0b0c0d0e0f10"}]}]}],"dictionary":{"mappingTable":[{}],"locationTable":[{}],"functionTable":[{}],"linkTable":[{}],"stringTable":[""],"attributeTable":[{}],"stackTable":[{}]}}`
	for _, maxBufferSize := range []int{0, 10} {
		t.Run(fmt.Sprintf("max_buffer_size=%d", maxBufferSize), func(t *testing.T) {
			dir := t.TempDir()
			filePath := filepath.Join(dir, strings.ReplaceAll(t.Name(), "/", "_")+".jsonl")
			content := []byte(dummyData)
			require.NoError(t, os.WriteFile(filePath, content, 0o644))

			doneCh := make(chan Stats)
			cfg := createDefaultReceiverConfig(nil, nil, nil, doneCh)
			cfg.(*Config).Profiles.MaxBufferSize = maxBufferSize
			cfg.(*Config).Profiles.JsonlFile = JsonlFile{Path: filePath}

			_, err := createProfilesReceiver(context.Background(), receiver.Settings{
				ID: component.ID{},
				TelemetrySettings: component.TelemetrySettings{
					Logger: zap.NewNop(),
				},
				BuildInfo: component.BuildInfo{},
			}, cfg, consumertest.NewNop())
			if maxBufferSize == 0 {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, bufio.ErrTooLong.Error())
			}
		})
	}
}

func TestProfilesGenerator_Delay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const delay = 1 * time.Hour
		sink := &consumertest.ProfilesSink{}
		cfg := createDefaultReceiverConfig(nil, nil, nil, nil)
		cfg.(*Config).Profiles.Jitter = &JitterRange{Min: delay, Max: delay}

		r, err := createProfilesReceiver(t.Context(), receiver.Settings{
			ID:                component.ID{},
			TelemetrySettings: component.TelemetrySettings{Logger: zap.NewNop()},
			BuildInfo:         component.BuildInfo{},
		}, cfg, sink)
		require.NoError(t, err)
		require.NoError(t, r.Start(t.Context(), componenttest.NewNopHost()))

		// all goroutines park on the delay timer after forwarding the first batch
		synctest.Wait()
		assert.Len(t, sink.AllProfiles(), 1)

		// advance the fake clock past the delay; goroutine forwards a second batch
		time.Sleep(delay)
		synctest.Wait()
		assert.Len(t, sink.AllProfiles(), 2)

		assert.NoError(t, r.Shutdown(t.Context()))
	})
}

func TestProfilesGenerator_ZSTDFile(t *testing.T) {
	const maxReplay = 1
	doneCh := make(chan Stats)
	sink := &consumertest.ProfilesSink{}
	cfg := createDefaultReceiverConfig(nil, nil, nil, doneCh)
	cfg.(*Config).Profiles.MaxReplay = maxReplay
	cfg.(*Config).Profiles.JsonlFile = JsonlFile{
		// testdata/profiles.jsonl.zstd was compressed from
		// testdata/profiles.jsonl using zstd cli
		Path:        filepath.Join("testdata", "profiles.jsonl.zstd"),
		Compression: compressionZSTD,
	}

	r, err := createProfilesReceiver(context.Background(), receiver.Settings{
		ID: component.ID{},
		TelemetrySettings: component.TelemetrySettings{
			Logger: zap.NewNop(),
		},
		BuildInfo: component.BuildInfo{},
	}, cfg, sink)
	require.NoError(t, err)

	err = r.Start(context.Background(), componenttest.NewNopHost())
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, r.Shutdown(context.Background()))
	}()

	stats := <-doneCh
	want := maxReplay * bytes.Count(demoProfiles, []byte("\n"))
	assert.Equal(t, want, stats.Requests)
	assert.Equal(t, want, len(sink.AllProfiles()))
}
