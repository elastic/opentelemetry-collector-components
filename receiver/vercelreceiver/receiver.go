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

package vercelreceiver // import "github.com/elastic/opentelemetry-collector-components/receiver/vercelreceiver"

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"

	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/encoding"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/elastic/opentelemetry-collector-components/internal/vercel"
)

var (
	_ receiver.Logs    = (*vercelReceiver)(nil)
	_ receiver.Metrics = (*vercelReceiver)(nil)
)

type vercelReceiver struct {
	cfg      *Config
	settings receiver.Settings
	logger   *zap.Logger

	encoding        vercel.EncodingExtension
	logsConsumer    consumer.Logs
	metricsConsumer consumer.Metrics

	server     *http.Server
	listener   net.Listener
	shutdownWG sync.WaitGroup
}

func newReceiver(cfg *Config, logsConsumer consumer.Logs, metricsConsumer consumer.Metrics, set receiver.Settings) *vercelReceiver {
	return &vercelReceiver{
		cfg:             cfg,
		logsConsumer:    logsConsumer,
		metricsConsumer: metricsConsumer,
		logger:          set.Logger,
		settings:        set,
	}
}

func (r *vercelReceiver) registerLogsConsumer(logsConsumer consumer.Logs) {
	r.logsConsumer = logsConsumer
}

func (r *vercelReceiver) registerMetricsConsumer(metricsConsumer consumer.Metrics) {
	r.metricsConsumer = metricsConsumer
}

func (r *vercelReceiver) Start(ctx context.Context, host component.Host) error {
	mux := http.NewServeMux()
	mux.HandleFunc(http.MethodPost+" "+r.cfg.Route, r.handlePayload)

	ext, ok := host.GetExtensions()[r.cfg.Encoding.Extension]
	if !ok {
		return fmt.Errorf("unknown extension %q", r.cfg.Encoding.Extension)
	}
	var okEncoding bool
	r.encoding, okEncoding = ext.(vercel.EncodingExtension)
	if !okEncoding {
		return fmt.Errorf("extension %q is not a Vercel encoding extension", r.cfg.Encoding.Extension)
	}

	var err error
	r.server, err = r.cfg.ServerConfig.ToServer(ctx, host.GetExtensions(), r.settings.TelemetrySettings, mux)
	if err != nil {
		return err
	}

	r.listener, err = r.cfg.ServerConfig.ToListener(ctx)
	if err != nil {
		return err
	}

	r.shutdownWG.Go(func() {
		if err := r.server.Serve(r.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			r.logger.Error("HTTP server error", zap.Error(err))
		}
	})

	r.logger.Info("vercel receiver started", zap.String("endpoint", r.listener.Addr().String()))
	return nil
}

func (r *vercelReceiver) Shutdown(ctx context.Context) error {
	if r.server == nil {
		return nil
	}
	err := r.server.Shutdown(ctx)
	r.shutdownWG.Wait()
	return err
}

func (r *vercelReceiver) handlePayload(w http.ResponseWriter, req *http.Request) {
	defer func() { _ = req.Body.Close() }()

	// Disable per-chunk flushing so the encoding extension produces one grouped
	// batch for the whole request, bounded by ServerConfig.MaxRequestBodySize.
	// Drain parser.Next until io.EOF so custom extensions emitting multiple
	// chunks are also merged and later parse errors cannot cause partial writes.
	parser, err := r.encoding.NewVercelParser(req.Body, encoding.WithFlushItems(0), encoding.WithFlushBytes(0))
	if errors.Is(err, io.EOF) {
		w.WriteHeader(http.StatusOK)
		return
	}
	if err != nil {
		r.logger.Error("failed to create vercel payload parser", zap.Error(err))
		writeParserError(w, err)
		return
	}

	var merged vercel.Payload
	for {
		chunk, err := parser.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			r.logger.Error("failed to parse vercel payload", zap.Error(err))
			writeParserError(w, err)
			return
		}
		if err := mergePayload(&merged, chunk); err != nil {
			r.logger.Error("failed to merge vercel payload", zap.Error(err))
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}

	if merged.Signal == "" {
		w.WriteHeader(http.StatusOK)
		return
	}
	r.consumePayload(w, req, merged)
}

func mergePayload(dst *vercel.Payload, chunk vercel.Payload) error {
	if chunk.Signal != vercel.SignalLogs && chunk.Signal != vercel.SignalMetrics {
		return errors.New("unsupported vercel signal")
	}
	if dst.Signal == "" {
		*dst = chunk
		return nil
	}
	if dst.Signal != chunk.Signal {
		return fmt.Errorf("mixed vercel signals in single request: %q and %q", dst.Signal, chunk.Signal)
	}
	if chunk.Signal == vercel.SignalLogs {
		chunk.Logs.ResourceLogs().MoveAndAppendTo(dst.Logs.ResourceLogs())
	} else {
		chunk.Metrics.ResourceMetrics().MoveAndAppendTo(dst.Metrics.ResourceMetrics())
	}
	return nil
}

func writeParserError(w http.ResponseWriter, err error) {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, err.Error(), http.StatusBadRequest)
}

func (r *vercelReceiver) consumePayload(w http.ResponseWriter, req *http.Request, payload vercel.Payload) {
	switch payload.Signal {
	case vercel.SignalLogs:
		if r.logsConsumer == nil {
			http.Error(w, "vercel logs payload received without logs consumer", http.StatusInternalServerError)
			return
		}
		if payload.Logs.LogRecordCount() > 0 {
			if err := r.logsConsumer.ConsumeLogs(req.Context(), payload.Logs); err != nil {
				r.logger.Error("failed to consume vercel logs", zap.Error(err))
				writeConsumeError(w, err)
				return
			}
		}
	case vercel.SignalMetrics:
		if r.metricsConsumer == nil {
			http.Error(w, "vercel metrics payload received without metrics consumer", http.StatusInternalServerError)
			return
		}
		if payload.Metrics.MetricCount() > 0 {
			if err := r.metricsConsumer.ConsumeMetrics(req.Context(), payload.Metrics); err != nil {
				r.logger.Error("failed to consume vercel metrics", zap.Error(err))
				writeConsumeError(w, err)
				return
			}
		}
	}
	w.WriteHeader(http.StatusOK)
}

func writeConsumeError(w http.ResponseWriter, err error) {
	statusCode, retryAfter := consumeErrorStatus(err)
	if retryAfter != "" {
		w.Header().Set("Retry-After", retryAfter)
	}
	http.Error(w, http.StatusText(statusCode), statusCode)
}

func consumeErrorStatus(err error) (int, string) {
	st := status.Convert(err)
	switch st.Code() {
	case codes.Unauthenticated:
		return http.StatusUnauthorized, ""
	case codes.PermissionDenied:
		return http.StatusForbidden, ""
	case codes.InvalidArgument:
		return http.StatusBadRequest, ""
	}
	if consumererror.IsPermanent(err) {
		return http.StatusBadRequest, ""
	}
	if st.Code() == codes.ResourceExhausted {
		return http.StatusTooManyRequests, retryAfterHeader(st)
	}
	return http.StatusServiceUnavailable, retryAfterHeader(st)
}

func retryAfterHeader(st *status.Status) string {
	for _, detail := range st.Details() {
		retryInfo, ok := detail.(*errdetails.RetryInfo)
		if !ok {
			continue
		}
		delay := retryInfo.GetRetryDelay()
		if !delay.IsValid() {
			return ""
		}
		secs, nanos := delay.GetSeconds(), delay.GetNanos()
		if secs < 0 || nanos < 0 {
			return ""
		}
		if nanos > 0 {
			secs++
		}
		return strconv.FormatInt(secs, 10)
	}
	return ""
}
