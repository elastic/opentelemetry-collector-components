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

package loadgenreceiver

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

// Run with LOADGEN_CORPUS_DIR pointing to the directory containing smoke and benchmark.
func TestCorpusReplayMemory(t *testing.T) {
	root := os.Getenv("LOADGEN_CORPUS_DIR")
	if root == "" {
		t.Skip("set LOADGEN_CORPUS_DIR to run against the traffic corpus")
	}
	info, err := os.Stat(root)
	if os.IsNotExist(err) {
		t.Skipf("traffic corpus directory %q does not exist", root)
	}
	require.NoError(t, err)
	require.True(t, info.IsDir(), "LOADGEN_CORPUS_DIR must point to a directory")

	for _, slice := range []struct{ name, extension string }{
		{"smoke", ".jsonl"},
		{"benchmark", ".jsonl.zst"},
	} {
		t.Run(slice.name, func(t *testing.T) {
			dir := filepath.Join(root, slice.name)
			data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
			require.NoError(t, err)
			var manifest struct {
				Signals map[string]int
				Stats   struct{ Items int }
			}
			require.NoError(t, json.Unmarshal(data, &manifest))

			var items int
			for _, signal := range []string{"logs", "metrics", "traces"} {
				t.Run(signal, func(t *testing.T) {
					path := filepath.Join(dir, signal+slice.extension)
					done := make(chan Stats, 1)
					cfg := createDefaultReceiverConfig(done, done, done, nil).(*Config)
					cfg.Logs.MaxReplay, cfg.Metrics.MaxReplay, cfg.Traces.MaxReplay = 1, 1, 1
					settings := receivertest.NewNopSettings(typ)
					sink := consumertest.NewNop()

					runtime.GC()
					var before, mem runtime.MemStats
					runtime.ReadMemStats(&before)
					var r component.Component
					switch signal {
					case "logs":
						cfg.Logs.Path = path
						r, err = createLogsReceiver(t.Context(), settings, cfg, sink)
					case "metrics":
						cfg.Metrics.Path = path
						r, err = createMetricsReceiver(t.Context(), settings, cfg, sink)
					case "traces":
						cfg.Traces.Path = path
						r, err = createTracesReceiver(t.Context(), settings, cfg, sink)
					}
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, r.Shutdown(t.Context())) })
					runtime.ReadMemStats(&mem)
					peak := mem.HeapAlloc
					require.NoError(t, r.Start(t.Context(), componenttest.NewNopHost()))

					ticker := time.NewTicker(10 * time.Millisecond)
					defer ticker.Stop()
					timeout := time.NewTimer(time.Minute)
					defer timeout.Stop()
					for {
						select {
						case <-ticker.C:
							runtime.ReadMemStats(&mem)
							peak = max(peak, mem.HeapAlloc)
						case stats := <-done:
							runtime.ReadMemStats(&mem)
							peak = max(peak, mem.HeapAlloc)
							t.Logf("batches=%d baseline_heap_B=%d peak_sampled_heap_B=%d allocated_B=%d allocs=%d", stats.Requests, before.HeapAlloc, peak, mem.TotalAlloc-before.TotalAlloc, mem.Mallocs-before.Mallocs)
							require.Less(t, peak, uint64(256<<20), "sampled heap while replaying one signal")
							require.Positive(t, manifest.Signals[signal])
							require.Equal(t, manifest.Signals[signal], stats.Requests)
							items += stats.LogRecords + stats.MetricDataPoints + stats.Spans
							return
						case <-timeout.C:
							t.Fatal("replay did not finish")
						}
					}
				})
			}
			require.Equal(t, manifest.Stats.Items, items)
		})
	}
}
