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
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestFileReplay(t *testing.T) {
	const large = 5 << 20
	batch := func(body string) string {
		return fmt.Sprintf(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":%q}}]}]}]}`, body)
	}
	contents := []byte(batch(strings.Repeat("x", large)) + "\r\n" + batch("short"))

	for _, suffix := range []string{".jsonl", ".jsonl.zst"} {
		t.Run(suffix, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "logs"+suffix)
			data := contents
			if suffix == ".jsonl.zst" {
				enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
				require.NoError(t, err)
				data = enc.EncodeAll(data, nil)
				require.NoError(t, enc.Close())
			}
			require.NoError(t, os.WriteFile(path, data, 0o600))

			done := make(chan Stats, 1)
			cfg := createDefaultReceiverConfig(done, nil, nil, nil).(*Config)
			cfg.Logs.Path = path
			cfg.Logs.MaxReplay = 2
			cfg.Concurrency = 3
			lengths := make(chan int, 4)
			sink, err := consumer.NewLogs(func(ctx context.Context, logs plog.Logs) error {
				size := len(logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str())
				select {
				case lengths <- size:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			require.NoError(t, err)

			r, err := createLogsReceiver(t.Context(), receivertest.NewNopSettings(typ), cfg, sink)
			require.NoError(t, err)
			require.NoError(t, r.Start(t.Context(), componenttest.NewNopHost()))
			t.Cleanup(func() { assert.NoError(t, r.Shutdown(t.Context())) })
			assert.Equal(t, Stats{Requests: 4, LogRecords: 4}, awaitReplay(t, done))
			close(lengths)
			var got []int
			for size := range lengths {
				got = append(got, size)
			}
			assert.ElementsMatch(t, []int{large, len("short"), large, len("short")}, got)
		})
	}
}

func TestFileReplayStopsAtMalformedLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("{}\n!\n{}\n"), 0o600))
	done := make(chan Stats, 1)
	cfg := createDefaultReceiverConfig(done, nil, nil, nil).(*Config)
	cfg.Logs.Path = path
	cfg.Concurrency = 3
	settings := receivertest.NewNopSettings(typ)
	core, logged := observer.New(zap.ErrorLevel)
	settings.Logger = zap.New(core)

	r, err := createLogsReceiver(t.Context(), settings, cfg, consumertest.NewNop())
	require.NoError(t, err)
	require.NoError(t, r.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() { assert.NoError(t, r.Shutdown(t.Context())) })
	assert.Equal(t, Stats{Requests: 1}, awaitReplay(t, done))
	entries := logged.All()
	require.Len(t, entries, 1)
	assert.Contains(t, entries[0].ContextMap()["error"], path+":2")
}

func TestFileReplayRejectsEmptyInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs.jsonl")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	cfg := createDefaultReceiverConfig(nil, nil, nil, nil).(*Config)
	cfg.Logs.Path = path
	_, err := createLogsReceiver(t.Context(), receivertest.NewNopSettings(typ), cfg, consumertest.NewNop())
	require.ErrorContains(t, err, "no batches")
}

func awaitReplay(t *testing.T, done <-chan Stats) Stats {
	t.Helper()
	select {
	case stats := <-done:
		return stats
	case <-time.After(30 * time.Second):
		t.Fatal("replay did not finish")
		return Stats{}
	}
}
