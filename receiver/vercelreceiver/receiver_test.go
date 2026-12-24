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

package vercelreceiver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/encoding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/elastic/opentelemetry-collector-components/internal/vercel"
	"github.com/elastic/opentelemetry-collector-components/receiver/vercelreceiver/hosttest"
)

func TestFactorySharesReceiver(t *testing.T) {
	endpoint := freeEndpoint(t)
	cfg := createDefaultConfig().(*Config)
	cfg.ServerConfig.NetAddr.Endpoint = endpoint
	cfg.Encoding.Extension = component.MustNewID("vercel")

	factory := NewFactory()
	logsReceiver, err := factory.CreateLogs(
		t.Context(),
		receivertest.NewNopSettings(component.MustNewType("vercel")),
		cfg,
		consumertest.NewNop(),
	)
	require.NoError(t, err)
	metricsReceiver, err := factory.CreateMetrics(
		t.Context(),
		receivertest.NewNopSettings(component.MustNewType("vercel")),
		cfg,
		consumertest.NewNop(),
	)
	require.NoError(t, err)

	host := hosttest.NewCustomHostWithExtensions(map[component.ID]component.Component{
		cfg.Encoding.Extension: &fakeVercelEncodingExtension{},
	})
	require.NoError(t, logsReceiver.Start(t.Context(), host))
	defer func() {
		require.NoError(t, logsReceiver.Shutdown(t.Context()))
	}()
	require.NoError(t, metricsReceiver.Start(t.Context(), host))
	require.NoError(t, metricsReceiver.Shutdown(t.Context()))
}

type logSample struct {
	projectID   string
	scopeFormat string
	body        string
}

type metricSample struct {
	projectID   string
	scopeFormat string
	name        string
	value       float64
}

type gaugePoint struct {
	name  string
	value float64
}

func TestRouteAcceptsPost(t *testing.T) {
	cases := []struct {
		name            string
		ext             fakeVercelEncodingExtension
		wantLogCalls    int
		wantLogs        []logSample
		wantMetricCalls int
		wantMetrics     []metricSample
	}{
		{
			name: "logs",
			ext: fakeVercelEncodingExtension{
				payloads: []vercel.Payload{logsChunk("proj-1", "vercel.logs", "first")},
			},
			wantLogCalls: 1,
			wantLogs:     []logSample{{projectID: "proj-1", scopeFormat: "vercel.logs", body: "first"}},
		},
		{
			name: "multi-chunk logs merged into single consume call",
			ext: fakeVercelEncodingExtension{
				payloads: []vercel.Payload{
					logsChunk("proj-1", "vercel.logs", "first"),
					logsChunk("proj-2", "vercel.auditlog.v1", "second", "third"),
				},
			},
			wantLogCalls: 1,
			wantLogs: []logSample{
				{projectID: "proj-1", scopeFormat: "vercel.logs", body: "first"},
				{projectID: "proj-2", scopeFormat: "vercel.auditlog.v1", body: "second"},
				{projectID: "proj-2", scopeFormat: "vercel.auditlog.v1", body: "third"},
			},
		},
		{
			name: "leading empty logs chunk followed by records",
			ext: fakeVercelEncodingExtension{
				payloads: []vercel.Payload{
					logsChunk("", ""),
					logsChunk("proj-1", "vercel.logs", "only"),
				},
			},
			wantLogCalls: 1,
			wantLogs:     []logSample{{projectID: "proj-1", scopeFormat: "vercel.logs", body: "only"}},
		},
		{
			name: "metrics",
			ext: fakeVercelEncodingExtension{
				payloads: []vercel.Payload{
					metricsChunk("proj-1", "vercel.speedinsights.v1", gaugePoint{name: "LCP", value: 1200.5}),
				},
			},
			wantMetricCalls: 1,
			wantMetrics:     []metricSample{{projectID: "proj-1", scopeFormat: "vercel.speedinsights.v1", name: "LCP", value: 1200.5}},
		},
		{
			name: "multi-chunk metrics merged into single consume call preserving resource, scope, and data points",
			ext: fakeVercelEncodingExtension{
				payloads: []vercel.Payload{
					metricsChunk("proj-1", "scope-a", gaugePoint{name: "LCP", value: 1200.5}),
					metricsChunk("proj-2", "scope-b", gaugePoint{name: "CLS", value: 0.12}, gaugePoint{name: "INP", value: 45.0}),
				},
			},
			wantMetricCalls: 1,
			wantMetrics: []metricSample{
				{projectID: "proj-1", scopeFormat: "scope-a", name: "LCP", value: 1200.5},
				{projectID: "proj-2", scopeFormat: "scope-b", name: "CLS", value: 0.12},
				{projectID: "proj-2", scopeFormat: "scope-b", name: "INP", value: 45.0},
			},
		},
		{
			name: "empty body returning io.EOF from NewVercelParser",
			ext:  fakeVercelEncodingExtension{parserErr: io.EOF},
		},
		{
			name: "empty stream",
		},
		{
			name: "empty logs payload",
			ext:  fakeVercelEncodingExtension{payloads: []vercel.Payload{logsChunk("", "")}},
		},
		{
			name: "empty metrics payload",
			ext:  fakeVercelEncodingExtension{payloads: []vercel.Payload{metricsChunk("", "")}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ext := tc.ext
			logsSink := &consumertest.LogsSink{}
			metricsSink := &consumertest.MetricsSink{}

			resp := postToReceiver(t, receiverPostOpts{
				ext:             &ext,
				logsConsumer:    logsSink,
				metricsConsumer: metricsSink,
			})

			assert.Equal(t, http.StatusOK, resp.statusCode)
			assert.Equal(t, int64(0), ext.gotOpts.FlushItems)
			assert.Equal(t, int64(0), ext.gotOpts.FlushBytes)

			assert.Len(t, logsSink.AllLogs(), tc.wantLogCalls)
			assert.Equal(t, len(tc.wantLogs), logsSink.LogRecordCount())
			assert.Equal(t, tc.wantLogs, collectLogSamples(logsSink.AllLogs()))

			assert.Len(t, metricsSink.AllMetrics(), tc.wantMetricCalls)
			assert.Equal(t, len(tc.wantMetrics), metricCount(metricsSink.AllMetrics()))
			assert.Equal(t, tc.wantMetrics, collectMetricSamples(t, metricsSink.AllMetrics()))
		})
	}
}

func TestRouteRequiresConsumer(t *testing.T) {
	cases := []struct {
		name    string
		payload vercel.Payload
	}{
		{name: "logs", payload: logsChunk("proj-1", "vercel.logs", "msg")},
		{name: "metrics", payload: metricsChunk("proj-1", "vercel.speedinsights.v1", gaugePoint{name: "LCP", value: 1})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := postToReceiver(t, receiverPostOpts{
				route: "/vercel",
				ext:   &fakeVercelEncodingExtension{payloads: []vercel.Payload{tc.payload}},
			})
			require.Equal(t, http.StatusInternalServerError, resp.statusCode)
		})
	}
}

func TestRouteReturnsErrors(t *testing.T) {
	parserErr := errors.New("parser error")
	maxBytesErr := &http.MaxBytesError{Limit: 10}
	sampleLogs := func() vercel.Payload { return logsChunk("proj-1", "vercel.logs", "msg") }
	sampleMetrics := func() vercel.Payload {
		return metricsChunk("proj-1", "vercel.speedinsights.v1", gaugePoint{name: "LCP", value: 1})
	}

	cases := []struct {
		name               string
		ext                fakeVercelEncodingExtension
		maxRequestBodySize int64
		body               string
		wantStatus         int
	}{
		{
			name:       "parser creation",
			ext:        fakeVercelEncodingExtension{parserErr: parserErr},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:               "request body exceeds max_request_body_size",
			ext:                fakeVercelEncodingExtension{payloads: []vercel.Payload{sampleLogs()}},
			maxRequestBodySize: 8,
			body:               `{"message":"exceeds limit"}`,
			wantStatus:         http.StatusRequestEntityTooLarge,
		},
		{
			name:       "parser next",
			ext:        fakeVercelEncodingExtension{nextErr: parserErr},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "later logs chunk parse error causes zero consumes",
			ext:        fakeVercelEncodingExtension{payloads: []vercel.Payload{sampleLogs()}, nextErr: parserErr},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "later metrics chunk parse error causes zero consumes",
			ext:        fakeVercelEncodingExtension{payloads: []vercel.Payload{sampleMetrics()}, nextErr: parserErr},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "later chunk max bytes error returns 413 with zero consumes",
			ext:        fakeVercelEncodingExtension{payloads: []vercel.Payload{sampleLogs()}, nextErr: fmt.Errorf("stream read: %w", maxBytesErr)},
			wantStatus: http.StatusRequestEntityTooLarge,
		},
		{
			name:       "unsupported signal",
			ext:        fakeVercelEncodingExtension{payloads: []vercel.Payload{{Signal: vercel.Signal("traces")}}},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "unsupported signal on later chunk causes zero consumes",
			ext:        fakeVercelEncodingExtension{payloads: []vercel.Payload{sampleLogs(), {Signal: vercel.Signal("traces")}}},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "mixed signals in single request causes zero consumes",
			ext:        fakeVercelEncodingExtension{payloads: []vercel.Payload{sampleLogs(), sampleMetrics()}},
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ext := tc.ext
			logsSink := &consumertest.LogsSink{}
			metricsSink := &consumertest.MetricsSink{}

			resp := postToReceiver(t, receiverPostOpts{
				maxRequestBodySize: tc.maxRequestBodySize,
				body:               tc.body,
				ext:                &ext,
				logsConsumer:       logsSink,
				metricsConsumer:    metricsSink,
			})

			assert.Equal(t, tc.wantStatus, resp.statusCode)
			assert.Empty(t, logsSink.AllLogs())
			assert.Empty(t, metricsSink.AllMetrics())
		})
	}
}

func TestRouteMapsConsumerErrors(t *testing.T) {
	t.Run("error status and retry-after mapping", func(t *testing.T) {
		cases := []struct {
			name           string
			err            error
			wantStatus     int
			wantRetryAfter string
		}{
			{name: "permanent error", err: consumererror.NewPermanent(errors.New("permanent failure")), wantStatus: http.StatusBadRequest},
			{name: "invalid argument", err: status.Error(codes.InvalidArgument, "invalid payload"), wantStatus: http.StatusBadRequest},
			{name: "invalid argument ignores RetryInfo", err: statusWithRetryInfo(t, codes.InvalidArgument, durationpb.New(5*time.Second)), wantStatus: http.StatusBadRequest},
			{name: "permanent resource exhausted maps to bad request without Retry-After", err: consumererror.NewPermanent(statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(5*time.Second))), wantStatus: http.StatusBadRequest},
			{name: "permanent unavailable maps to bad request without Retry-After", err: consumererror.NewPermanent(statusWithRetryInfo(t, codes.Unavailable, durationpb.New(5*time.Second))), wantStatus: http.StatusBadRequest},
			{name: "unauthenticated", err: status.Error(codes.Unauthenticated, "missing credentials"), wantStatus: http.StatusUnauthorized},
			{name: "permanent unauthenticated preserves 401", err: consumererror.NewPermanent(status.Error(codes.Unauthenticated, "missing credentials")), wantStatus: http.StatusUnauthorized},
			{name: "permission denied", err: status.Error(codes.PermissionDenied, "access denied"), wantStatus: http.StatusForbidden},
			{name: "permanent permission denied preserves 403", err: consumererror.NewPermanent(status.Error(codes.PermissionDenied, "access denied")), wantStatus: http.StatusForbidden},
			{name: "resource exhausted without RetryInfo", err: status.Error(codes.ResourceExhausted, "throttled"), wantStatus: http.StatusTooManyRequests},
			{name: "resource exhausted with RetryInfo", err: statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(5*time.Second)), wantStatus: http.StatusTooManyRequests, wantRetryAfter: "5"},
			{name: "resource exhausted rounds sub-second RetryDelay up to 1s", err: statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(500*time.Millisecond)), wantStatus: http.StatusTooManyRequests, wantRetryAfter: "1"},
			{name: "resource exhausted rounds fractional RetryDelay up to 2s", err: statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(1500*time.Millisecond)), wantStatus: http.StatusTooManyRequests, wantRetryAfter: "2"},
			{name: "wrapped resource exhausted with RetryInfo", err: fmt.Errorf("downstream: %w", statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(12*time.Second))), wantStatus: http.StatusTooManyRequests, wantRetryAfter: "12"},
			{name: "resource exhausted with zero retry delay", err: statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(0)), wantStatus: http.StatusTooManyRequests, wantRetryAfter: "0"},
			{name: "resource exhausted with negative sub-second retry delay omits header", err: statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(-500*time.Millisecond)), wantStatus: http.StatusTooManyRequests},
			{name: "resource exhausted with negative retry delay omits header", err: statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(-5*time.Second)), wantStatus: http.StatusTooManyRequests},
			{name: "resource exhausted with nil retry delay omits header", err: statusWithRetryInfo(t, codes.ResourceExhausted, nil), wantStatus: http.StatusTooManyRequests},
			{name: "unavailable without RetryInfo", err: status.Error(codes.Unavailable, "broker unavailable"), wantStatus: http.StatusServiceUnavailable},
			{name: "unavailable with RetryInfo", err: statusWithRetryInfo(t, codes.Unavailable, durationpb.New(10*time.Second)), wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "10"},
			{name: "deadline exceeded with RetryInfo", err: statusWithRetryInfo(t, codes.DeadlineExceeded, durationpb.New(3*time.Second)), wantStatus: http.StatusServiceUnavailable, wantRetryAfter: "3"},
			{name: "context deadline exceeded", err: context.DeadlineExceeded, wantStatus: http.StatusServiceUnavailable},
			{name: "plain transient error", err: errors.New("consumer error"), wantStatus: http.StatusServiceUnavailable},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rec := httptest.NewRecorder()
				writeConsumeError(rec, tc.err)

				assert.Equal(t, tc.wantStatus, rec.Code)
				assert.Equal(t, http.StatusText(tc.wantStatus)+"\n", rec.Body.String())
				if tc.wantRetryAfter == "" {
					assert.Empty(t, rec.Header().Values("Retry-After"))
				} else {
					assert.Equal(t, tc.wantRetryAfter, rec.Header().Get("Retry-After"))
				}
			})
		}
	})

	t.Run("http route wires consumer errors per signal", func(t *testing.T) {
		consumeErr := statusWithRetryInfo(t, codes.ResourceExhausted, durationpb.New(5*time.Second))
		cases := []struct {
			name            string
			payload         vercel.Payload
			logsConsumer    consumer.Logs
			metricsConsumer consumer.Metrics
		}{
			{
				name:            "logs",
				payload:         logsChunk("proj-1", "vercel.logs", "msg"),
				logsConsumer:    consumertest.NewErr(consumeErr),
				metricsConsumer: consumertest.NewNop(),
			},
			{
				name:            "metrics",
				payload:         metricsChunk("proj-1", "vercel.speedinsights.v1", gaugePoint{name: "LCP", value: 1}),
				logsConsumer:    consumertest.NewNop(),
				metricsConsumer: consumertest.NewErr(consumeErr),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				resp := postToReceiver(t, receiverPostOpts{
					ext:             &fakeVercelEncodingExtension{payloads: []vercel.Payload{tc.payload}},
					logsConsumer:    tc.logsConsumer,
					metricsConsumer: tc.metricsConsumer,
				})

				assert.Equal(t, http.StatusTooManyRequests, resp.statusCode)
				assert.Equal(t, http.StatusText(http.StatusTooManyRequests)+"\n", resp.body)
				assert.Equal(t, "5", resp.header.Get("Retry-After"))
			})
		}
	})
}

func TestStartRequiresVercelEncoding(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.ServerConfig.NetAddr.Endpoint = "localhost:0"
	cfg.Encoding.Extension = component.MustNewID("vercel")

	cases := []struct {
		name       string
		extensions map[component.ID]component.Component
		wantError  string
	}{
		{
			name:       "unknown extension",
			extensions: map[component.ID]component.Component{},
			wantError:  `unknown extension "vercel"`,
		},
		{
			name: "wrong extension type",
			extensions: map[component.ID]component.Component{
				cfg.Encoding.Extension: &fakeExtension{},
			},
			wantError: `extension "vercel" is not a Vercel encoding extension`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rcvr := newReceiver(cfg, consumertest.NewNop(), nil, receivertest.NewNopSettings(component.MustNewType("vercel")))
			err := rcvr.Start(t.Context(), hosttest.NewCustomHostWithExtensions(tc.extensions))
			require.EqualError(t, err, tc.wantError)
		})
	}
}

type receiverPostOpts struct {
	route              string
	maxRequestBodySize int64
	body               string
	ext                *fakeVercelEncodingExtension
	logsConsumer       consumer.Logs
	metricsConsumer    consumer.Metrics
}

type postResponse struct {
	statusCode int
	header     http.Header
	body       string
}

func postToReceiver(t *testing.T, opts receiverPostOpts) postResponse {
	t.Helper()

	cfg := createDefaultConfig().(*Config)
	cfg.ServerConfig.NetAddr.Endpoint = "localhost:0"
	cfg.ServerConfig.MaxRequestBodySize = opts.maxRequestBodySize
	if opts.route != "" {
		cfg.Route = opts.route
	}
	cfg.Encoding.Extension = component.MustNewID("vercel")

	ext := opts.ext
	if ext == nil {
		ext = &fakeVercelEncodingExtension{}
	}
	rcvr := newReceiver(cfg, opts.logsConsumer, opts.metricsConsumer, receivertest.NewNopSettings(component.MustNewType("vercel")))
	require.NoError(t, rcvr.Start(t.Context(), hosttest.NewCustomHostWithExtensions(map[component.ID]component.Component{
		cfg.Encoding.Extension: ext,
	})))
	defer func() {
		require.NoError(t, rcvr.Shutdown(t.Context()))
	}()

	body := opts.body
	if body == "" {
		body = `{}`
	}
	resp, err := http.Post("http://"+rcvr.listener.Addr().String()+cfg.Route, "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()

	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return postResponse{
		statusCode: resp.StatusCode,
		header:     resp.Header.Clone(),
		body:       string(respBody),
	}
}

func statusWithRetryInfo(t *testing.T, code codes.Code, delay *durationpb.Duration) error {
	t.Helper()

	st, err := status.New(code, "secret backend detail").WithDetails(&errdetails.RetryInfo{RetryDelay: delay})
	require.NoError(t, err)
	return st.Err()
}

type fakeVercelEncodingExtension struct {
	payloads  []vercel.Payload
	parserErr error
	nextErr   error
	gotOpts   encoding.DecoderOptions
}

func (*fakeVercelEncodingExtension) Start(context.Context, component.Host) error {
	return nil
}

func (*fakeVercelEncodingExtension) Shutdown(context.Context) error {
	return nil
}

func (f *fakeVercelEncodingExtension) NewVercelParser(reader io.Reader, opts ...encoding.DecoderOption) (vercel.PayloadParser, error) {
	f.gotOpts = encoding.NewDecoderOptions(opts...)
	if _, err := io.ReadAll(reader); err != nil {
		return nil, err
	}
	if f.parserErr != nil {
		return nil, f.parserErr
	}
	return &fakeVercelPayloadParser{payloads: f.payloads, nextErr: f.nextErr}, nil
}

type fakeVercelPayloadParser struct {
	payloads []vercel.Payload
	index    int
	nextErr  error
}

func (p *fakeVercelPayloadParser) Next() (vercel.Payload, error) {
	if p.index < len(p.payloads) {
		payload := p.payloads[p.index]
		p.index++
		return payload, nil
	}
	if p.nextErr != nil {
		return vercel.Payload{}, p.nextErr
	}
	return vercel.Payload{}, io.EOF
}

type fakeExtension struct{}

func (*fakeExtension) Start(context.Context, component.Host) error {
	return nil
}

func (*fakeExtension) Shutdown(context.Context) error {
	return nil
}

func logsChunk(projectID, scopeFormat string, bodies ...string) vercel.Payload {
	logs := plog.NewLogs()
	if projectID == "" && len(bodies) == 0 {
		return vercel.Payload{Signal: vercel.SignalLogs, Logs: logs}
	}
	rl := logs.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("vercel.project.id", projectID)
	sl := rl.ScopeLogs().AppendEmpty()
	sl.Scope().Attributes().PutStr("encoding.format", scopeFormat)
	for _, body := range bodies {
		sl.LogRecords().AppendEmpty().Body().SetStr(body)
	}
	return vercel.Payload{Signal: vercel.SignalLogs, Logs: logs}
}

func metricsChunk(projectID, scopeFormat string, points ...gaugePoint) vercel.Payload {
	metrics := pmetric.NewMetrics()
	if projectID == "" && len(points) == 0 {
		return vercel.Payload{Signal: vercel.SignalMetrics, Metrics: metrics}
	}
	rm := metrics.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("vercel.project.id", projectID)
	sm := rm.ScopeMetrics().AppendEmpty()
	sm.Scope().Attributes().PutStr("encoding.format", scopeFormat)
	ts := pcommon.NewTimestampFromTime(time.Unix(1779444000, 0))
	for _, pt := range points {
		m := sm.Metrics().AppendEmpty()
		m.SetName(pt.name)
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetTimestamp(ts)
		dp.SetDoubleValue(pt.value)
	}
	return vercel.Payload{Signal: vercel.SignalMetrics, Metrics: metrics}
}

func collectLogSamples(batches []plog.Logs) []logSample {
	var got []logSample
	for _, batch := range batches {
		for i := range batch.ResourceLogs().Len() {
			rl := batch.ResourceLogs().At(i)
			projID, _ := rl.Resource().Attributes().Get("vercel.project.id")
			for j := range rl.ScopeLogs().Len() {
				sl := rl.ScopeLogs().At(j)
				scopeFmt, _ := sl.Scope().Attributes().Get("encoding.format")
				for k := range sl.LogRecords().Len() {
					got = append(got, logSample{
						projectID:   projID.AsString(),
						scopeFormat: scopeFmt.AsString(),
						body:        sl.LogRecords().At(k).Body().AsString(),
					})
				}
			}
		}
	}
	return got
}

func collectMetricSamples(t *testing.T, batches []pmetric.Metrics) []metricSample {
	t.Helper()

	var got []metricSample
	for _, batch := range batches {
		for i := range batch.ResourceMetrics().Len() {
			rm := batch.ResourceMetrics().At(i)
			projID, _ := rm.Resource().Attributes().Get("vercel.project.id")
			for j := range rm.ScopeMetrics().Len() {
				sm := rm.ScopeMetrics().At(j)
				scopeFmt, _ := sm.Scope().Attributes().Get("encoding.format")
				for k := range sm.Metrics().Len() {
					m := sm.Metrics().At(k)
					require.Equal(t, pmetric.MetricTypeGauge, m.Type())
					require.Equal(t, 1, m.Gauge().DataPoints().Len())
					dp := m.Gauge().DataPoints().At(0)
					assert.NotZero(t, dp.Timestamp())
					got = append(got, metricSample{
						projectID:   projID.AsString(),
						scopeFormat: scopeFmt.AsString(),
						name:        m.Name(),
						value:       dp.DoubleValue(),
					})
				}
			}
		}
	}
	return got
}

func metricCount(metrics []pmetric.Metrics) int {
	count := 0
	for _, item := range metrics {
		count += item.MetricCount()
	}
	return count
}

func freeEndpoint(t *testing.T) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()
	return listener.Addr().String()
}
