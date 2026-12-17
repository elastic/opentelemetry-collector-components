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

package entityanalyticsreceiver // import "github.com/elastic/opentelemetry-collector-components/receiver/entityanalyticsreceiver"

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
	"go.uber.org/zap/exp/zapslog"

	"github.com/elastic/entcollect"
	"github.com/elastic/opentelemetry-collector-components/receiver/entityanalyticsreceiver/internal/metadata"
)

var _ component.Component = (*entityAnalyticsReceiver)(nil)

type entityAnalyticsReceiver struct {
	cfg          *Config
	consumer     consumer.Logs
	logger       *zap.Logger
	buildVersion string
	cancel       context.CancelFunc
	wg           sync.WaitGroup
}

func newReceiver(params receiver.Settings, cfg *Config, cons consumer.Logs) *entityAnalyticsReceiver {
	return &entityAnalyticsReceiver{
		cfg:          cfg,
		consumer:     cons,
		logger:       params.Logger,
		buildVersion: params.BuildInfo.Version,
	}
}

// Start resolves the storage extension, opens a named store for the
// configured provider, and spawns the sync loop goroutine.
//
// Consistency: after a successful sync the receiver commits provider
// state (buffer.Commit) based on ConsumeLogs returning nil. That
// means the pipeline accepted the batch, not necessarily that events
// are durably written to Elasticsearch. With the default agentless
// pipeline (synchronous ES exporter, no batch processor) acceptance
// and durable write coincide. Async exporters or batch processors
// decouple the two: state may advance before export completes,
// creating a replay window bounded by document idempotency
// (deterministic _id) and the full sync interval.
func (r *entityAnalyticsReceiver) Start(_ context.Context, host component.Host) error {
	registry, err := resolveRegistry(host, r.cfg.StorageID)
	if err != nil {
		return fmt.Errorf("resolving storage registry: %w", err)
	}
	store, err := registry.Store("entity_analytics." + r.cfg.Provider)
	if err != nil {
		return fmt.Errorf("opening store: %w", err)
	}

	factory, ok := Get(r.cfg.Provider)
	if !ok {
		return fmt.Errorf("unknown provider %q", r.cfg.Provider)
	}
	var provCfg *confmap.Conf
	if len(r.cfg.ProviderConfig) > 0 {
		provCfg = confmap.NewFromStringMap(r.cfg.ProviderConfig)
	}
	provider, err := factory(provCfg)
	if err != nil {
		return fmt.Errorf("creating provider %q: %w", r.cfg.Provider, err)
	}

	slogger := slog.New(zapslog.NewHandler(r.logger.Core()))

	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.wg.Add(1)
	go r.run(ctx, store, provider, slogger)
	return nil
}

func (r *entityAnalyticsReceiver) Shutdown(_ context.Context) error {
	if r.cancel != nil {
		r.cancel()
	}
	r.wg.Wait()
	return nil
}

// run drives the sync loop. Full syncs run on their own timer, starting
// at once, and incremental syncs on a ticker at UpdateInterval, but only
// once a full sync has been committed, so IncrementalSync never runs
// against unestablished state. The ticker restarts after each full sync,
// so an incremental sync does not follow one at once.
func (r *entityAnalyticsReceiver) run(ctx context.Context, store entcollect.Store, provider entcollect.Provider, log *slog.Logger) {
	defer r.wg.Done()

	pub := newPublisher(r.consumer, r.cfg.Provider, metadata.ScopeName, r.buildVersion)

	sched := fullSchedule{interval: r.cfg.SyncInterval, initialRetry: r.cfg.UpdateInterval}
	fullTimer := time.NewTimer(0)
	defer fullTimer.Stop()
	ticker := time.NewTicker(r.cfg.UpdateInterval)
	defer ticker.Stop()

	fullSync := func() {
		err := r.doSync(ctx, store, provider, pub, log, true)
		fullTimer.Reset(sched.next(err))
		ticker.Reset(r.cfg.UpdateInterval)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-fullTimer.C:
			fullSync()
		case <-ticker.C:
			// The full timer and a tick often fall due together, since
			// the first retry wait and usually SyncInterval are
			// multiples of UpdateInterval. The full sync goes first.
			select {
			case <-fullTimer.C:
				fullSync()
				continue
			default:
			}
			if sched.committed {
				_ = r.doSync(ctx, store, provider, pub, log, false)
			}
		}
	}
}

// fullSchedule decides how long to wait before the next full sync.
type fullSchedule struct {
	interval     time.Duration // between full syncs that are committed
	initialRetry time.Duration // before retrying the first failure

	committed bool          // a full sync has been committed
	retry     time.Duration // the last wait after a failed full sync
}

// next records the result of a full sync, as returned by doSync, and
// returns the wait before the next one. After a committed sync, complete
// or not, it is the interval, and the retry wait starts again. After a
// failed sync, it is initialRetry, doubling after each further failure,
// up to the interval, so a full sync that keeps failing does not run at
// every incremental sync.
func (s *fullSchedule) next(err error) time.Duration {
	if err == nil || incomplete(err) {
		s.committed = true
		s.retry = 0
		return s.interval
	}
	if s.retry == 0 {
		s.retry = s.initialRetry
	} else {
		s.retry *= 2
	}
	s.retry = min(s.retry, s.interval)
	return s.retry
}

// doSync runs one sync (full or incremental) and commits the buffer if
// the sync succeeded or was incomplete. It returns nil if the sync
// succeeded and was committed, an *entcollect.IncompleteError if it was
// incomplete and committed, and any other error if nothing was
// committed.
//
// An incomplete sync finished but could not collect some data, which is
// fetched again no sooner than the next full sync. Its changes must still
// be committed: some providers have already published deletions whose
// state they leave for the caller to save, and a sync with a lasting
// enrichment failure would otherwise never be committed.
func (r *entityAnalyticsReceiver) doSync(ctx context.Context, store entcollect.Store, provider entcollect.Provider, pub entcollect.Publisher, log *slog.Logger, full bool) error {
	kind := "full"
	if !full {
		kind = "incremental"
	}
	r.logger.Info("starting sync", zap.String("kind", kind))

	buf := entcollect.NewBuffer(store)
	var err error
	if full {
		err = provider.FullSync(ctx, buf, pub, log)
	} else {
		err = provider.IncrementalSync(ctx, buf, pub, log)
	}
	if err != nil && !incomplete(err) {
		buf.Discard()
		r.logger.Error("sync failed", zap.String("kind", kind), zap.Error(err))
		return err
	}
	if cerr := buf.Commit(); cerr != nil {
		r.logger.Error("committing sync state", zap.String("kind", kind), zap.Error(cerr))
		return cerr
	}
	if err != nil {
		r.logger.Warn("sync incomplete", zap.String("kind", kind), zap.Error(err))
		return err
	}
	r.logger.Info("sync complete", zap.String("kind", kind))
	return nil
}

// incomplete reports whether err is an *entcollect.IncompleteError: the
// sync finished, but some data could not be collected.
func incomplete(err error) bool {
	var ie *entcollect.IncompleteError
	return errors.As(err, &ie)
}
