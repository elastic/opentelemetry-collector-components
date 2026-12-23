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

package apikeyauthextension

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/client"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/extension/extensiontest"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/elastic/go-elasticsearch/v8/typedapi/security/hasprivileges"
	"github.com/elastic/go-elasticsearch/v8/typedapi/types"

	"github.com/elastic/opentelemetry-collector-components/extension/apikeyauthextension/internal/metadata"
)

const user = "test"

var successfulResponse = hasprivileges.Response{
	Application: map[string]types.ResourcePrivileges{
		"my_app": map[string]types.Privileges{
			"the_resource": {
				"write": true,
			},
		},
	},
	Username:        user,
	HasAllRequested: true,
}

func TestAuthenticator(t *testing.T) {
	for name, testcase := range map[string]struct {
		handler http.HandlerFunc
		header  map[string][]string

		expectedUsername string
		expectedAPIKeyID string
		expectedErr      string
	}{
		"success": {
			handler:          newCannedHasPrivilegesHandler(successfulResponse),
			expectedUsername: "test",
			expectedAPIKeyID: "id",
		},
		"error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "a_type",
					Reason: func() *string {
						reason := "a_reason"
						return &reason
					}(),
				},
				Status: 400,
			}),
			expectedErr: `rpc error: code = Internal desc = error checking privileges: status: 400, failed: [a_type], reason: a_reason`,
		},
		"auth_error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "auth_reason",
					Reason: func() *string {
						reason := "auth_reason"
						return &reason
					}(),
				},
				Status: 401,
			}),
			expectedErr: `rpc error: code = Unauthenticated desc = status: 401, failed: [auth_reason], reason: auth_reason`,
		},
		"server_503_error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "unavailable",
					Reason: func() *string {
						reason := "service_unavailable"
						return &reason
					}(),
				},
				Status: 503,
			}),
			expectedErr: `rpc error: code = ResourceExhausted desc = failed to check privileges`,
		},
		"server_429_error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "too_many_requests",
					Reason: func() *string {
						reason := "too many requests"
						return &reason
					}(),
				},
				Status: 429,
			}),
			expectedErr: `rpc error: code = ResourceExhausted desc = failed to check privileges`,
		},
		"server_504_error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "gateway_timeout",
					Reason: func() *string {
						reason := "gateway timeout"
						return &reason
					}(),
				},
				Status: 504,
			}),
			expectedErr: `rpc error: code = ResourceExhausted desc = failed to check privileges`,
		},
		"server_502_typed_error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "bad_gateway",
					Reason: func() *string {
						reason := "bad gateway"
						return &reason
					}(),
				},
				Status: 502,
			}),
			expectedErr: `rpc error: code = ResourceExhausted desc = failed to check privileges`,
		},
		"server_500_error": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "internal_server_error",
					Reason: func() *string {
						reason := "something broke"
						return &reason
					}(),
				},
				Status: 500,
			}),
			expectedErr: "rpc error: code = Internal desc = error checking privileges: status: 500, failed: [internal_server_error], reason: something broke",
		},
		"proxy_502_error": {
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusBadGateway)
			},
			expectedErr: `rpc error: code = Unavailable desc = server error: EOF`,
		},
		"missing_privileges": {
			handler:     newCannedHasPrivilegesHandler(hasprivileges.Response{HasAllRequested: false}),
			expectedErr: `rpc error: code = PermissionDenied desc = unauthorized`,
		},
		"deployment_deleted_410": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "security_exception",
					Reason: func() *string {
						reason := "deployment deleted"
						return &reason
					}(),
				},
				Status: 410,
			}),
			expectedErr: `rpc error: code = NotFound desc = resource not found: status: 410, failed: [security_exception], reason: deployment deleted`,
		},
		"deployment_not_found_404": {
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "index_not_found_exception",
					Reason: func() *string {
						reason := "no such index"
						return &reason
					}(),
				},
				Status: 404,
			}),
			expectedErr: `rpc error: code = NotFound desc = resource not found: status: 404, failed: [index_not_found_exception], reason: no such index`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := newMockElasticsearch(t, testcase.handler)
			authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))

			ctx, err := authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
			})
			if testcase.expectedErr != "" {
				assert.EqualError(t, err, testcase.expectedErr)
				return
			}
			assert.NoError(t, err)

			clientInfo := client.FromContext(ctx)
			require.NotNil(t, clientInfo.Auth)
			assert.Equal(t, []string{"username", "api_key"}, clientInfo.Auth.GetAttributeNames())
			assert.Equal(t, testcase.expectedUsername, clientInfo.Auth.GetAttribute("username"))
			assert.Equal(t, testcase.expectedAPIKeyID, clientInfo.Auth.GetAttribute("api_key"))
		})
	}
}

func TestAuthenticator_ApplicationPrivileges(t *testing.T) {
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		var body hasprivileges.Request
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, hasprivileges.Request{
			Application: []types.ApplicationPrivilegesCheck{{
				Application: "my_app",
				Resources:   []string{"the_resource"},
				Privileges:  []string{"read", "write"},
			}},
		}, body)
		assert.NoError(t, json.NewEncoder(w).Encode(successfulResponse))
	})

	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Resources:   []string{"the_resource"},
		Privileges:  []string{"read", "write"},
	}}
	authenticator := newTestAuthenticator(t, srv, config)
	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	assert.NoError(t, err)
}

func TestAuthenticator_CanonicalizesAuthorizationScheme(t *testing.T) {
	encoded := base64.StdEncoding.EncodeToString([]byte("id:secret"))
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "ApiKey "+encoded, r.Header.Get("Authorization"))
		newCannedHasPrivilegesHandler(successfulResponse).ServeHTTP(w, r)
	})
	authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))

	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"APIKey " + encoded},
	})
	require.NoError(t, err)
}

func TestAuthenticator_CachingIgnoresAuthorizationSchemeCase(t *testing.T) {
	for _, tc := range []struct {
		name         string
		firstScheme  string
		secondScheme string
	}{
		{
			name:         "APIKey_then_ApiKey",
			firstScheme:  "APIKey",
			secondScheme: "ApiKey",
		},
		{
			name:         "ApiKey_then_APIKey",
			firstScheme:  "ApiKey",
			secondScheme: "APIKey",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				newCannedHasPrivilegesHandler(successfulResponse).ServeHTTP(w, r)
			})
			authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))
			encoded := base64.StdEncoding.EncodeToString([]byte("id:secret"))

			_, err := authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {tc.firstScheme + " " + encoded},
			})
			require.NoError(t, err)

			_, err = authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {tc.secondScheme + " " + encoded},
			})
			require.NoError(t, err)
			assert.Equal(t, 1, calls, "equivalent authorization schemes should share a cache entry")
		})
	}
}

func TestAuthenticator_Caching(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		h := newCannedHasPrivilegesHandler(successfulResponse)
		h.ServeHTTP(w, r)
		calls++
	})
	authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))

	ctx, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.NoError(t, err)
	clientInfo := client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 1, calls)

	ctx, err = authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.NoError(t, err)
	clientInfo = client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 1, calls) // cache hit, no additional calls

	ctx, err = authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id2:secret1"))},
	})
	require.NoError(t, err)
	clientInfo = client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id2", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 2, calls) // cache miss

	// Cache hit on ID, different secret
	_, err = authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id2:secret2"))},
	})
	assert.EqualError(t, err, `rpc error: code = Unauthenticated desc = unauthorized`)
}

// TestAuthenticator_GoneCaching verifies that a 410 Gone response from Elasticsearch
// is cached so subsequent requests for the same API key do not re-hit the gone cluster,
// while a 404 Not Found (potentially transient) is never cached.
func TestAuthenticator_GoneCaching(t *testing.T) {
	goneErr := types.ElasticsearchError{
		ErrorCause: types.ErrorCause{
			Type: "security_exception",
			Reason: func() *string {
				reason := "deployment deleted"
				return &reason
			}(),
		},
		Status: http.StatusGone,
	}
	notFoundErr := types.ElasticsearchError{
		ErrorCause: types.ErrorCause{
			Type: "index_not_found_exception",
			Reason: func() *string {
				reason := "no such index"
				return &reason
			}(),
		},
		Status: http.StatusNotFound,
	}

	t.Run("410_is_cached", func(t *testing.T) {
		calls := 0
		srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
			newCannedErrorHandler(goneErr).ServeHTTP(w, r)
		})
		auth := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))
		apiKey := "ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))

		_, err := auth.Authenticate(context.Background(), map[string][]string{"Authorization": {apiKey}})
		assert.ErrorContains(t, err, "code = NotFound")
		assert.Equal(t, 1, calls)

		// Second call — must be served from cache, no additional ES round-trip.
		_, err = auth.Authenticate(context.Background(), map[string][]string{"Authorization": {apiKey}})
		assert.ErrorContains(t, err, "code = NotFound")
		assert.Equal(t, 1, calls, "expected cache hit: ES should not be called again for a 410")
	})

	t.Run("404_is_not_cached", func(t *testing.T) {
		calls := 0
		srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
			newCannedErrorHandler(notFoundErr).ServeHTTP(w, r)
		})
		auth := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))
		apiKey := "ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))

		_, err := auth.Authenticate(context.Background(), map[string][]string{"Authorization": {apiKey}})
		assert.ErrorContains(t, err, "code = NotFound")
		assert.Equal(t, 1, calls)

		// Second call — must reach ES again since 404 is not cached.
		_, err = auth.Authenticate(context.Background(), map[string][]string{"Authorization": {apiKey}})
		assert.ErrorContains(t, err, "code = NotFound")
		assert.Equal(t, 2, calls, "expected cache miss: 404 should not be cached as it may be transient")
	})
}

func TestAuthenticator_CachingPreservesErrorCode(t *testing.T) {
	calls := 0
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		h := newCannedHasPrivilegesHandler(hasprivileges.Response{
			Username:        user,
			HasAllRequested: false,
		})
		h.ServeHTTP(w, r)
	})
	testAuth := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))

	_, err := testAuth.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.PermissionDenied, st.Code())
	require.Equal(t, 1, calls)

	_, err = testAuth.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.Error(t, err)
	st, ok = status.FromError(err)
	require.True(t, ok)
	assert.Equal(t, codes.PermissionDenied, st.Code())
	assert.Equal(t, 1, calls) // cache hit, no additional calls
}

func TestAuthenticator_UserAgent(t *testing.T) {
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		wantPrefix := "OpenTelemetry Collector/latest ("
		userAgent := r.Header.Get("User-Agent")
		assert.Truef(t, strings.HasPrefix(userAgent, wantPrefix), "want prefix %s; got %s", wantPrefix, userAgent)
		assert.NoError(t, json.NewEncoder(w).Encode(successfulResponse))
	})

	authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))
	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	assert.NoError(t, err)
}

func TestAuthenticator_ErrorWithDetails(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		handler      http.HandlerFunc
		primeAuth    string
		auth         string
		wantCode     codes.Code
		wantMsg      string
		wantMetadata map[string]string
	}{
		{
			name:     "invalid_header",
			handler:  newCannedHasPrivilegesHandler(successfulResponse),
			auth:     "Bearer invalid",
			wantCode: codes.Unauthenticated,
			wantMsg:  "\"ApiKey\" prefix not found, expected \"ApiKey\" <value>",
			wantMetadata: map[string]string{
				"component": metadata.Type.String(),
				"api_key":   "unknown",
			},
		},
		{
			name:      "api_key_collision",
			handler:   newCannedHasPrivilegesHandler(successfulResponse),
			primeAuth: "ApiKey " + base64.StdEncoding.EncodeToString([]byte("collision_id:secret1")),
			auth:      "ApiKey " + base64.StdEncoding.EncodeToString([]byte("collision_id:secret2")),
			wantCode:  codes.Unauthenticated,
			wantMsg:   "unauthorized",
			wantMetadata: map[string]string{
				"component": metadata.Type.String(),
				"api_key":   "collision_id",
			},
		},
		{
			name: "missing_privileges",
			handler: newCannedHasPrivilegesHandler(hasprivileges.Response{
				Username:        user,
				HasAllRequested: false,
			}),
			auth:     "ApiKey " + base64.StdEncoding.EncodeToString([]byte("no_privs_id:secret")),
			wantCode: codes.PermissionDenied,
			wantMsg:  "unauthorized",
			wantMetadata: map[string]string{
				"component": metadata.Type.String(),
				"api_key":   "no_privs_id",
			},
		},
		{
			name: "deployment_deleted_410_gone",
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "security_exception",
					Reason: func() *string {
						reason := "deployment deleted"
						return &reason
					}(),
				},
				Status: 410,
			}),
			auth:     "ApiKey " + base64.StdEncoding.EncodeToString([]byte("gone_id:secret")),
			wantCode: codes.NotFound,
			wantMsg:  "resource not found: status: 410, failed: [security_exception], reason: deployment deleted",
			wantMetadata: map[string]string{
				"component": metadata.Type.String(),
				"api_key":   "gone_id",
			},
		},
		{
			name: "not_found_404",
			handler: newCannedErrorHandler(types.ElasticsearchError{
				ErrorCause: types.ErrorCause{
					Type: "security_exception",
					Reason: func() *string {
						reason := "no such resource"
						return &reason
					}(),
				},
				Status: 404,
			}),
			auth:     "ApiKey " + base64.StdEncoding.EncodeToString([]byte("notfound_id:secret")),
			wantCode: codes.NotFound,
			wantMsg:  "resource not found: status: 404, failed: [security_exception], reason: no such resource",
			wantMetadata: map[string]string{
				"component": metadata.Type.String(),
				"api_key":   "notfound_id",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockElasticsearch(t, tc.handler)
			authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))

			if tc.primeAuth != "" {
				_, err := authenticator.Authenticate(context.Background(), map[string][]string{
					"Authorization": {tc.primeAuth},
				})
				require.NoError(t, err)
			}

			_, err := authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {tc.auth},
			})
			require.Error(t, err)

			st, ok := status.FromError(err)
			require.True(t, ok)
			require.Equal(t, tc.wantCode, st.Code())
			require.Equal(t, tc.wantMsg, st.Message())

			details := st.Details()
			require.Len(t, details, 1)

			errorInfo, ok := details[0].(*errdetails.ErrorInfo)
			require.True(t, ok)
			require.Equal(t, "ingest.elastic.co", errorInfo.Domain)
			require.Equal(t, tc.wantMetadata, errorInfo.Metadata)
		})
	}
}

func TestAuthenticator_RetryInfoDetails(t *testing.T) {
	t.Parallel()

	retryableHandler := newCannedErrorHandler(types.ElasticsearchError{
		ErrorCause: types.ErrorCause{
			Type: "unavailable",
			Reason: func() *string {
				reason := "service_unavailable"
				return &reason
			}(),
		},
		Status: 503,
	})

	cases := []struct {
		name           string
		clientRetry    ClientRetryConfig
		wantRetryInfo  bool
		wantRetryDelay time.Duration
	}{
		{
			name: "enabled_includes_retry_info",
			clientRetry: ClientRetryConfig{
				Enabled:    true,
				RetryDelay: 3 * time.Second,
			},
			wantRetryInfo:  true,
			wantRetryDelay: 3 * time.Second,
		},
		{
			name: "disabled_omits_retry_info",
			clientRetry: ClientRetryConfig{
				Enabled:    false,
				RetryDelay: 3 * time.Second,
			},
			wantRetryInfo: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockElasticsearch(t, retryableHandler)

			cfg := createDefaultConfig().(*Config)
			cfg.ClientRetry = tc.clientRetry
			authenticator := newTestAuthenticator(t, srv, cfg)

			_, err := authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
			})
			require.Error(t, err)

			st, ok := status.FromError(err)
			require.True(t, ok)
			require.Equal(t, codes.ResourceExhausted, st.Code())

			details := st.Details()

			var (
				errorInfo *errdetails.ErrorInfo
				retryInfo *errdetails.RetryInfo
			)
			for _, detail := range details {
				switch v := detail.(type) {
				case *errdetails.ErrorInfo:
					errorInfo = v
				case *errdetails.RetryInfo:
					retryInfo = v
				}
			}

			require.NotNil(t, errorInfo, "expected ErrorInfo details")
			assert.Equal(t, "ingest.elastic.co", errorInfo.Domain)
			assert.Equal(t, metadata.Type.String(), errorInfo.Metadata["component"])
			assert.Equal(t, "id", errorInfo.Metadata["api_key"])

			if tc.wantRetryInfo {
				require.NotNil(t, retryInfo, "expected RetryInfo details")
				require.NotNil(t, retryInfo.RetryDelay, "expected RetryDelay field")
				assert.Equal(t, tc.wantRetryDelay, retryInfo.RetryDelay.AsDuration())
			} else {
				assert.Nil(t, retryInfo, "did not expect RetryInfo details")
			}
		})
	}
}

func TestAuthenticatorHasPrivilegesTermination(t *testing.T) {
	t.Parallel()

	t.Run("local timeout returns resource exhausted with retry info", func(t *testing.T) {
		srv := newMockElasticsearch(t, func(http.ResponseWriter, *http.Request) {
			time.Sleep(50 * time.Millisecond)
		})

		cfg := createDefaultConfig().(*Config)
		cfg.ElasticsearchRetry.Enabled = false
		cfg.ClientRetry.Enabled = true
		cfg.ClientRetry.RetryDelay = 3 * time.Second
		cfg.ClientConfig.Timeout = 20 * time.Millisecond

		authenticator := newTestAuthenticator(t, srv, cfg)

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		_, err := authenticator.Authenticate(ctx, map[string][]string{
			"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
		})
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.ResourceExhausted, st.Code())
		assert.Equal(t, "failed to check privileges", st.Message())

		var retryInfo *errdetails.RetryInfo
		for _, detail := range st.Details() {
			if info, ok := detail.(*errdetails.RetryInfo); ok {
				retryInfo = info
				break
			}
		}
		require.NotNil(t, retryInfo, "expected RetryInfo details")
		require.NotNil(t, retryInfo.RetryDelay, "expected RetryDelay field")
		assert.Equal(t, 3*time.Second, retryInfo.RetryDelay.AsDuration())
	})

	t.Run("parent deadline returns unavailable", func(t *testing.T) {
		srv := newMockElasticsearch(t, func(http.ResponseWriter, *http.Request) {
			time.Sleep(50 * time.Millisecond)
		})

		cfg := createDefaultConfig().(*Config)
		cfg.ElasticsearchRetry.Enabled = false
		cfg.ClientConfig.Timeout = 200 * time.Millisecond

		authenticator := newTestAuthenticator(t, srv, cfg)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		_, err := authenticator.Authenticate(ctx, map[string][]string{
			"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
		})
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Unavailable, st.Code())
		assert.Contains(t, st.Message(), "context deadline exceeded")
	})

	t.Run("parent cancel returns canceled", func(t *testing.T) {
		srv := newMockElasticsearch(t, func(http.ResponseWriter, *http.Request) {
			time.Sleep(50 * time.Millisecond)
		})

		cfg := createDefaultConfig().(*Config)
		cfg.ElasticsearchRetry.Enabled = false
		cfg.ClientRetry.Enabled = false
		cfg.ClientConfig.Timeout = 200 * time.Millisecond

		authenticator := newTestAuthenticator(t, srv, cfg)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := authenticator.Authenticate(ctx, map[string][]string{
			"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
		})
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.Canceled, st.Code())
		assert.Equal(t, "request canceled", st.Message())
	})
}

func TestIsRetryableOverloadError(t *testing.T) {
	t.Parallel()

	assert.False(t, isRetryableOverloadError(&types.ElasticsearchError{
		ErrorCause: types.ErrorCause{Type: "unavailable"},
		Status:     http.StatusServiceUnavailable,
	}))
	assert.True(t, isRetryableOverloadError(retryableOverloadError{cause: context.Canceled}))
}

func TestAuthenticator_CacheKeyHeaders(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		h := newCannedHasPrivilegesHandler(successfulResponse)
		h.ServeHTTP(w, r)
		calls++
	})
	config := createDefaultConfig().(*Config)
	config.Cache.KeyHeaders = []string{"X-Tenant-Id"}
	authenticator := newTestAuthenticator(t, srv, config)

	// Missing X-Tenant-Id header should result in an error.
	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.EqualError(t, err, `error computing cache key: missing header "X-Tenant-Id"`)

	ctx, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"X-Tenant-Id":   {"tenant1"},
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.NoError(t, err)
	clientInfo := client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 1, calls)

	// Different x-tenant-id header value should result in a cache miss,
	// despite the API Key ID being the same.
	ctx, err = authenticator.Authenticate(context.Background(), map[string][]string{
		"x-tenant-id":   {"tenant2"},
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret2"))},
	})
	require.NoError(t, err)
	clientInfo = client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 2, calls)
}

func TestAuthenticator_CacheKeyMetadata(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		h := newCannedHasPrivilegesHandler(successfulResponse)
		h.ServeHTTP(w, r)
		calls++
	})
	config := createDefaultConfig().(*Config)
	config.Cache.KeyMetadata = []string{"X-Tenant-Id"}
	authenticator := newTestAuthenticator(t, srv, config)

	// Missing X-Tenant-Id header should result in an error.
	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.EqualError(t, err, `error computing cache key: missing client metadata "X-Tenant-Id"`)

	withMetadata := client.NewContext(context.Background(), client.Info{
		Metadata: client.NewMetadata(map[string][]string{
			"X-Tenant-Id": {"tenant1"},
		}),
	})
	ctx, err := authenticator.Authenticate(withMetadata, map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
	})
	require.NoError(t, err)
	clientInfo := client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 1, calls)

	// Different x-tenant-id header value should result in a cache miss,
	// despite the API Key ID being the same.
	withMetadata2 := client.NewContext(context.Background(), client.Info{
		Metadata: client.NewMetadata(map[string][]string{
			"X-Tenant-Id": {"tenant2"},
		}),
	})
	ctx, err = authenticator.Authenticate(withMetadata2, map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret2"))},
	})
	require.NoError(t, err)
	clientInfo = client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
	assert.Equal(t, 2, calls)
}

func TestAuthenticator_CacheKeyMetadataMultipleValues(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "my_app/resource:a/write"))
	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Privileges:  []string{"write"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Resource-Name",
			Format:   "resource:%s",
		}},
	}}
	config.Cache.KeyMetadata = []string{"X-Resource-Name"}
	authenticator := newTestAuthenticator(t, srv, config)
	authenticate := func(values ...string) error {
		return authenticateWithMetadata(authenticator, map[string][]string{"X-Resource-Name": values})
	}

	require.NoError(t, authenticate("a"))
	require.NoError(t, authenticate("a"))
	assert.Equal(t, 1, calls)

	// A cached decision for [a] must not authorize [a, b].
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("a", "b")))
	assert.Equal(t, 2, calls)

	// A single value that looks like a value list must not collide with it.
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate(`a" "b`)))
	assert.Equal(t, 3, calls)
}

func TestAuthenticator_CacheKeyQuoted(t *testing.T) {
	// Each pair joins to the same space-separated string: "a b c d".
	for _, tc := range []struct {
		name          string
		first, second [3]string // API Key ID, X-A, X-B
	}{
		{name: "header values", first: [3]string{"a", "b c", "d"}, second: [3]string{"a", "b", "c d"}},
		{name: "id and header value", first: [3]string{"a b", "c", "d"}, second: [3]string{"a", "b c", "d"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				newCannedHasPrivilegesHandler(successfulResponse).ServeHTTP(w, r)
			})
			config := createDefaultConfig().(*Config)
			config.Cache.KeyHeaders = []string{"X-A", "X-B"}
			authenticator := newTestAuthenticator(t, srv, config)
			for _, req := range [][3]string{tc.first, tc.second} {
				_, err := authenticator.Authenticate(context.Background(), map[string][]string{
					"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte(req[0]+":secret"))},
					"X-A":           {req[1]},
					"X-B":           {req[2]},
				})
				// A shared key would fail the second request: its API Key
				// would not match the cached one.
				require.NoError(t, err)
			}
			assert.Equal(t, 2, calls)
		})
	}
}

func TestAuthenticator_CacheTTL(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		h := newCannedHasPrivilegesHandler(successfulResponse)
		h.ServeHTTP(w, r)
		calls++
	})
	config := createDefaultConfig().(*Config)
	config.Cache.TTL = time.Nanosecond
	authenticator := newTestAuthenticator(t, srv, config)

	for i := 0; i < 10; i++ {
		ctx, err := authenticator.Authenticate(context.Background(), map[string][]string{
			"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id1:secret1"))},
		})
		require.NoError(t, err)
		clientInfo := client.FromContext(ctx)
		assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
		assert.Equal(t, "id1", clientInfo.Auth.GetAttribute("api_key"))
		assert.Equal(t, i+1, calls) // every attempt should be a cache miss due to the short TTL
		time.Sleep(time.Millisecond)
	}
}

func TestAuthenticator_AuthorizationHeader(t *testing.T) {
	srv := newMockElasticsearch(t, newCannedHasPrivilegesHandler(successfulResponse))
	for name, testcase := range map[string]struct {
		headers     map[string][]string
		expectedErr string
	}{
		"uppercase_header": {
			headers: map[string][]string{
				"Authorization": {
					"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			},
		},
		"lowercase_header": {
			headers: map[string][]string{
				"authorization": {
					"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			},
		},
		"mixedcase_header": {
			headers: map[string][]string{
				"aUthOrizAtiOn": {
					"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			},
		},
		// elastic-transport-go emits "APIKey"
		"APIKey_scheme": {
			headers: map[string][]string{
				"Authorization": {
					"APIKey " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			},
		},
		"apikey_scheme_lowercase": {
			headers: map[string][]string{
				"Authorization": {
					"apikey " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			},
		},
		"missing_header": {
			headers:     map[string][]string{},
			expectedErr: `rpc error: code = Unauthenticated desc = missing header "Authorization", expected "ApiKey <value>"`,
		},
		"invalid_scheme": {
			headers: map[string][]string{
				"Authorization": {
					"Bearer " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			},
			expectedErr: `rpc error: code = Unauthenticated desc = "ApiKey" prefix not found, expected "ApiKey" <value>`,
		},
		"invalid_base64": {
			headers: map[string][]string{
				"Authorization": {"ApiKey not_base64"},
			},
			expectedErr: "rpc error: code = Unauthenticated desc = illegal base64 data at input byte 3",
		},
		"invalid_encoded_apikey": {
			headers: map[string][]string{
				"Authorization": {
					"ApiKey " + base64.StdEncoding.EncodeToString([]byte("junk")),
				},
			},
			expectedErr: "rpc error: code = Unauthenticated desc = invalid API Key",
		},
	} {
		t.Run(name, func(t *testing.T) {
			authenticator := newTestAuthenticator(t, srv, createDefaultConfig().(*Config))
			_, err := authenticator.Authenticate(context.Background(), testcase.headers)
			if testcase.expectedErr != "" {
				assert.EqualError(t, err, testcase.expectedErr)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestAuthenticator_CustomHeader(t *testing.T) {
	encoded := base64.StdEncoding.EncodeToString([]byte("id:secret"))
	for name, testcase := range map[string]struct {
		header      string
		scheme      string
		headers     map[string][]string
		expectedErr string
	}{
		"raw_key": {
			header:  "X-Amz-Firehose-Access-Key",
			headers: map[string][]string{"X-Amz-Firehose-Access-Key": {encoded}},
		},
		"raw_key_lowercase_header": {
			header:  "X-Amz-Firehose-Access-Key",
			headers: map[string][]string{"x-amz-firehose-access-key": {encoded}},
		},
		"custom_scheme": {
			header:  "X-Api-Key",
			scheme:  "Bearer",
			headers: map[string][]string{"X-Api-Key": {"bearer " + encoded}},
		},
		"custom_scheme_wrong_scheme": {
			header:      "X-Api-Key",
			scheme:      "Bearer",
			headers:     map[string][]string{"X-Api-Key": {"ApiKey " + encoded}},
			expectedErr: "rpc error: code = Unauthenticated desc = \"Bearer\" prefix not found, expected \"Bearer\" <value>",
		},
		"raw_key_surrounding_whitespace": {
			header:  "X-Amz-Firehose-Access-Key",
			headers: map[string][]string{"X-Amz-Firehose-Access-Key": {"  " + encoded + " \n"}},
		},
		"custom_scheme_surrounding_whitespace": {
			header:  "X-Api-Key",
			scheme:  "Bearer",
			headers: map[string][]string{"X-Api-Key": {" Bearer " + encoded + "\t"}},
		},
		"raw_key_missing_header": {
			header:      "X-Amz-Firehose-Access-Key",
			headers:     map[string][]string{},
			expectedErr: `rpc error: code = Unauthenticated desc = missing header "X-Amz-Firehose-Access-Key", expected "<value>"`,
		},
		"raw_key_ignores_authorization_header": {
			header:      "X-Amz-Firehose-Access-Key",
			headers:     map[string][]string{"Authorization": {"ApiKey " + encoded}},
			expectedErr: `rpc error: code = Unauthenticated desc = missing header "X-Amz-Firehose-Access-Key", expected "<value>"`,
		},
		"raw_key_with_scheme_prefix": {
			header:      "X-Amz-Firehose-Access-Key",
			headers:     map[string][]string{"X-Amz-Firehose-Access-Key": {"ApiKey " + encoded}},
			expectedErr: "rpc error: code = Unauthenticated desc = illegal base64 data at input byte 6",
		},
	} {
		t.Run(name, func(t *testing.T) {
			// Elasticsearch must always receive the key as "Authorization: ApiKey <value>".
			srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "ApiKey "+encoded, r.Header.Get("Authorization"))
				assert.NoError(t, json.NewEncoder(w).Encode(successfulResponse))
			})
			config := createDefaultConfig().(*Config)
			config.Header = testcase.header
			config.Scheme = testcase.scheme
			authenticator := newTestAuthenticator(t, srv, config)
			_, err := authenticator.Authenticate(context.Background(), testcase.headers)
			if testcase.expectedErr != "" {
				assert.EqualError(t, err, testcase.expectedErr)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestAuthenticator_DynamicResources(t *testing.T) {
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		var body hasprivileges.Request
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, hasprivileges.Request{
			Application: []types.ApplicationPrivilegesCheck{{
				Application: "my_app",
				Resources:   []string{"static-resource", "resource:my-resource"},
				Privileges:  []string{"write"},
			}},
		}, body)
		assert.NoError(t, json.NewEncoder(w).Encode(successfulResponse))
	})

	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Privileges:  []string{"write"},
		Resources:   []string{"static-resource"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Resource-Name",
			Format:   "resource:%s",
		}},
	}}
	config.Cache.KeyMetadata = []string{"X-Resource-Name"}
	authenticator := newTestAuthenticator(t, srv, config)

	withMetadata := client.NewContext(context.Background(), client.Info{
		Metadata: client.NewMetadata(map[string][]string{
			"X-Resource-Name": {"my-resource"},
		}),
	})
	ctx, err := authenticator.Authenticate(withMetadata, map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	assert.NoError(t, err)
	clientInfo := client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id", clientInfo.Auth.GetAttribute("api_key"))
}

func TestAuthenticator_DynamicResourcesMultipleValues(t *testing.T) {
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		var body hasprivileges.Request
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, hasprivileges.Request{
			Application: []types.ApplicationPrivilegesCheck{{
				Application: "my_app",
				Resources:   []string{"resource:my-resource", "resource:another-resource"},
				Privileges:  []string{"write"},
			}},
		}, body)
		assert.NoError(t, json.NewEncoder(w).Encode(successfulResponse))
	})

	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Privileges:  []string{"write"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Resource-Name",
			Format:   "resource:%s",
		}},
	}}
	config.Cache.KeyMetadata = []string{"X-Resource-Name"}
	authenticator := newTestAuthenticator(t, srv, config)

	withMetadata := client.NewContext(context.Background(), client.Info{
		Metadata: client.NewMetadata(map[string][]string{
			"X-Resource-Name": {"my-resource", "another-resource"},
		}),
	})
	ctx, err := authenticator.Authenticate(withMetadata, map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	assert.NoError(t, err)
	clientInfo := client.FromContext(ctx)
	assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
	assert.Equal(t, "id", clientInfo.Auth.GetAttribute("api_key"))
}

func TestAuthenticator_DynamicResourcesMissingMetadata(t *testing.T) {
	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Privileges:  []string{"write"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Resource-Name",
			Format:   "resource:%s",
		}},
	}}
	config.Cache.KeyMetadata = []string{"X-Resource-Name"}
	authenticator := newTestAuthenticator(t, newMockElasticsearch(t, newCannedHasPrivilegesHandler(successfulResponse)), config)

	// Missing metadata should return an error, since it is required
	// to be in the cache key, and that is computed before formatting
	// the dynamic resource for checking application privileges.
	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	require.Error(t, err)
	assert.EqualError(t, err, `error computing cache key: missing client metadata "X-Resource-Name"`)
}

func TestAuthenticator_DynamicResourcesMissingMetadataInHasPrivileges(t *testing.T) {
	// This tests the edge case where metadata is missing during hasPrivileges check
	// (though in practice this shouldn't happen since cache key validation happens first)
	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Privileges:  []string{"write"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Resource-Name",
			Format:   "resource:%s",
		}},
	}}
	// Don't include in cache key metadata to allow it to pass cache key check
	// but fail in hasPrivileges
	config.Cache.KeyMetadata = []string{}
	authenticator := newTestAuthenticator(t, newMockElasticsearch(t, newCannedHasPrivilegesHandler(successfulResponse)), config)

	// Missing metadata should return InvalidArgument (client error), not Unavailable
	_, err := authenticator.Authenticate(context.Background(), map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	require.Error(t, err)

	// Should be InvalidArgument, not Unavailable
	st, ok := status.FromError(err)
	require.True(t, ok, "Expected gRPC status error")
	assert.Equal(t, codes.InvalidArgument, st.Code())
	assert.Equal(t, st.Message(), `missing client metadata "X-Resource-Name" required for dynamic resource`)
}

func TestAuthenticator_DynamicResourcesEmptyValue(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "my_app/resource:a/write"))
	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "my_app",
		Privileges:  []string{"write"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Resource-Name",
			Format:   "resource:%s",
		}},
	}}
	config.Cache.KeyMetadata = []string{"X-Resource-Name"}
	authenticator := newTestAuthenticator(t, srv, config)
	authenticate := func(value string) error {
		return authenticateWithMetadata(authenticator, map[string][]string{"X-Resource-Name": {value}})
	}

	// An empty value is present, not missing: it is checked as the
	// resource "resource:", which this key is not granted.
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("")))
	assert.Equal(t, 1, calls)

	// It has its own cache key, so it neither reuses nor poisons the
	// decision for a real value.
	require.NoError(t, authenticate("a"))
	assert.Equal(t, 2, calls)
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("")))
	assert.Equal(t, 2, calls)
}

func TestRetryBackoff(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg      RetryConfig
		attempts []struct {
			n   int
			min time.Duration
			max time.Duration
		}
		expectNil bool
	}{
		"exponential_with_jitter": {
			cfg: RetryConfig{
				Enabled:         true,
				InitialInterval: 100 * time.Millisecond,
				MaxInterval:     5 * time.Second,
			},
			// Base doubles each attempt; equal jitter yields [base/2, base).
			attempts: []struct {
				n   int
				min time.Duration
				max time.Duration
			}{
				{1, 50 * time.Millisecond, 100 * time.Millisecond},
				{2, 100 * time.Millisecond, 200 * time.Millisecond},
				{3, 200 * time.Millisecond, 400 * time.Millisecond},
				{4, 400 * time.Millisecond, 800 * time.Millisecond},
				{5, 800 * time.Millisecond, 1600 * time.Millisecond},
			},
		},
		"capped_at_max_interval": {
			cfg: RetryConfig{
				Enabled:         true,
				InitialInterval: 1 * time.Second,
				MaxInterval:     2 * time.Second,
			},
			attempts: []struct {
				n   int
				min time.Duration
				max time.Duration
			}{
				{1, 500 * time.Millisecond, 1 * time.Second},
				{2, 1 * time.Second, 2 * time.Second},
				{3, 1 * time.Second, 2 * time.Second},
				{4, 1 * time.Second, 2 * time.Second},
			},
		},
		"disabled_returns_nil": {
			cfg:       RetryConfig{Enabled: false},
			expectNil: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			fn := retryBackoff(tc.cfg)
			if tc.expectNil {
				require.Nil(t, fn)
				return
			}
			require.NotNil(t, fn)
			for _, a := range tc.attempts {
				d := fn(a.n)
				assert.GreaterOrEqual(t, d, a.min, "attempt %d", a.n)
				assert.Less(t, d, a.max, "attempt %d", a.n)
			}
		})
	}
}

func TestAuthenticator_RetryOnTransientError(t *testing.T) {
	tests := []struct {
		name         string
		configMutate func(*Config)
	}{
		{
			name: "elasticsearch_retry",
			configMutate: func(cfg *Config) {
				cfg.ElasticsearchRetry.InitialInterval = time.Millisecond
				cfg.ElasticsearchRetry.MaxInterval = 10 * time.Millisecond
			},
		},
		{
			name: "retry_legacy",
			configMutate: func(cfg *Config) {
				cfg.Retry.InitialInterval = time.Millisecond
				cfg.Retry.MaxInterval = 10 * time.Millisecond
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls <= 2 {
					w.WriteHeader(http.StatusServiceUnavailable)
					_ = json.NewEncoder(w).Encode(types.ElasticsearchError{
						ErrorCause: types.ErrorCause{Type: "unavailable"},
						Status:     503,
					})
					return
				}
				_ = json.NewEncoder(w).Encode(successfulResponse)
			})

			config := createDefaultConfig().(*Config)
			tc.configMutate(config)
			authenticator := newTestAuthenticator(t, srv, config)

			ctx, err := authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
			})
			require.NoError(t, err)
			require.Equal(t, 3, calls)

			clientInfo := client.FromContext(ctx)
			require.NotNil(t, clientInfo.Auth)
			assert.Equal(t, user, clientInfo.Auth.GetAttribute("username"))
		})
	}
}

func TestAuthenticator_RetryDisabled(t *testing.T) {
	tests := []struct {
		name         string
		configMutate func(*Config)
	}{
		{
			name: "elasticsearch_retry",
			configMutate: func(cfg *Config) {
				cfg.ElasticsearchRetry.Enabled = false
			},
		},
		{
			name: "retry_legacy",
			configMutate: func(cfg *Config) {
				cfg.Retry.Enabled = false
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(types.ElasticsearchError{
					ErrorCause: types.ErrorCause{Type: "unavailable"},
					Status:     503,
				})
			})

			config := createDefaultConfig().(*Config)
			tc.configMutate(config)
			authenticator := newTestAuthenticator(t, srv, config)

			_, err := authenticator.Authenticate(context.Background(), map[string][]string{
				"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
			})
			require.Error(t, err)

			st, ok := status.FromError(err)
			require.True(t, ok)
			assert.Equal(t, codes.ResourceExhausted, st.Code())
			require.Equal(t, 1, calls)
		})
	}
}

func TestAuthenticator_AnyOf(t *testing.T) {
	required := []ApplicationPrivilegesConfig{{
		Application: "base",
		Privileges:  []string{"use"},
		Resources:   []string{"*"},
	}}
	for _, tc := range []struct {
		name       string
		required   []ApplicationPrivilegesConfig
		grants     []string
		wantCode   codes.Code
		wantIDs    []string
		withoutIDs bool
	}{
		{name: "first alternative", grants: []string{"apm/-/event:write"}, wantIDs: []string{"apm"}},
		{name: "second alternative", grants: []string{"streams/source:_default_/write"}, wantIDs: []string{"default_source"}},
		{name: "both alternatives", grants: []string{"apm/-/event:write", "streams/source:_default_/write"}, wantIDs: []string{"apm", "default_source"}},
		{name: "existing config with no IDs", grants: []string{"apm/-/event:write"}, withoutIDs: true},
		{name: "no alternative", grants: []string{"streams/source:other/write"}, wantCode: codes.PermissionDenied},
		{name: "required and alternative", required: required, grants: []string{"base/*/use", "apm/-/event:write"}, wantIDs: []string{"apm"}},
		{name: "alternative without required", required: required, grants: []string{"apm/-/event:write"}, wantCode: codes.PermissionDenied},
		{name: "required without alternative", required: required, grants: []string{"base/*/use"}, wantCode: codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, tc.grants...))
			config := createDefaultConfig().(*Config)
			config.ApplicationPrivileges = tc.required
			config.AnyOf = apmOrDefaultSource()
			if !tc.withoutIDs {
				config.AnyOf[0].ID = "apm"
				config.AnyOf[1].ID = "default_source"
			}
			authenticator := newTestAuthenticator(t, srv, config)
			headers := map[string][]string{
				"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
			}

			// Exercise the uncached result and then the cached result.
			for range 2 {
				ctx, err := authenticator.Authenticate(t.Context(), headers)
				require.Equal(t, tc.wantCode, status.Code(err))
				auth := client.FromContext(ctx).Auth
				if tc.wantCode != codes.OK {
					assert.Nil(t, auth)
					continue
				}
				require.NotNil(t, auth)
				assert.Equal(t, "id", auth.GetAttribute("api_key"))
				if tc.withoutIDs {
					assert.NotContains(t, auth.GetAttributeNames(), MatchedPrivilegeSetIDsAttribute)
					assert.Nil(t, auth.GetAttribute(MatchedPrivilegeSetIDsAttribute))
					continue
				}
				assert.Contains(t, auth.GetAttributeNames(), MatchedPrivilegeSetIDsAttribute)
				ids, ok := auth.GetAttribute(MatchedPrivilegeSetIDsAttribute).([]string)
				require.True(t, ok)
				require.Equal(t, tc.wantIDs, ids)

				// Mutating the returned slice must leave the cached result intact.
				ids[0] = "changed"
			}
			assert.Equal(t, 1, calls, "all privileges must be checked in a single request")
		})
	}
}

func TestAuthenticator_AnyOfMatchedIDsWithSkippedAlternative(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "apm/-/event:write"))
	config := createDefaultConfig().(*Config)
	config.AnyOf = apmOrDynamicSource()
	config.AnyOf[0], config.AnyOf[1] = config.AnyOf[1], config.AnyOf[0]
	config.AnyOf[0].ID = "named_source"
	config.AnyOf[1].ID = "apm"
	config.Cache.KeyMetadata = []string{"X-Source-Id"}
	authenticator := newTestAuthenticator(t, srv, config)

	// Missing source metadata skips the first entry. Elasticsearch reports
	// HasAllRequested based on the single APM check that it received.
	headers := map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	}
	for range 2 {
		ctx, err := authenticator.Authenticate(t.Context(), headers)
		require.NoError(t, err)
		auth := client.FromContext(ctx).Auth
		require.NotNil(t, auth)
		assert.Equal(t, []string{"apm"}, auth.GetAttribute(MatchedPrivilegeSetIDsAttribute))
	}
	assert.Equal(t, 1, calls)
}

func TestAuthenticator_AnyOfMatchedIDsWithPartialGrant(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "example/first/write", "example/third/write"))
	config := createDefaultConfig().(*Config)
	for _, id := range []string{"first", "second", "third"} {
		config.AnyOf = append(config.AnyOf, PrivilegeSetConfig{
			ID: id,
			ApplicationPrivileges: []ApplicationPrivilegesConfig{{
				Application: "example",
				Privileges:  []string{"write"},
				Resources:   []string{id},
			}},
		})
	}
	authenticator := newTestAuthenticator(t, srv, config)
	headers := map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	}

	// The denied middle alternative makes HasAllRequested false, so every
	// granted alternative must be found by evaluating each one.
	for range 2 {
		ctx, err := authenticator.Authenticate(t.Context(), headers)
		require.NoError(t, err)
		auth := client.FromContext(ctx).Auth
		require.NotNil(t, auth)
		assert.Equal(t, []string{"first", "third"}, auth.GetAttribute(MatchedPrivilegeSetIDsAttribute))
	}
	assert.Equal(t, 1, calls)
}

func TestAuthenticator_AnyOfMatchedIDsCacheScopedBySource(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "example/legacy:a/write", "example/scoped:b/write"))
	config := createDefaultConfig().(*Config)
	config.Cache.KeyMetadata = []string{"X-Source-Id"}
	for _, id := range []string{"legacy", "scoped"} {
		config.AnyOf = append(config.AnyOf, PrivilegeSetConfig{
			ID: id,
			ApplicationPrivileges: []ApplicationPrivilegesConfig{{
				Application: "example",
				Privileges:  []string{"write"},
				DynamicResources: []DynamicResource{{
					Metadata: "X-Source-Id",
					Format:   id + ":%s",
				}},
			}},
		})
	}
	authenticator := newTestAuthenticator(t, srv, config)
	headers := map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	}
	for _, request := range []struct {
		source    string
		wantID    string
		wantCalls int
	}{
		{source: "a", wantID: "legacy", wantCalls: 1},
		{source: "b", wantID: "scoped", wantCalls: 2},
		{source: "a", wantID: "legacy", wantCalls: 2},
		{source: "b", wantID: "scoped", wantCalls: 2},
	} {
		ctx := client.NewContext(t.Context(), client.Info{
			Metadata: client.NewMetadata(map[string][]string{"X-Source-Id": {request.source}}),
		})
		ctx, err := authenticator.Authenticate(ctx, headers)
		require.NoError(t, err)
		auth := client.FromContext(ctx).Auth
		require.NotNil(t, auth)
		assert.Equal(t, []string{request.wantID}, auth.GetAttribute(MatchedPrivilegeSetIDsAttribute), "source %q", request.source)
		assert.Equal(t, request.wantCalls, calls, "source %q", request.source)
	}
}

func TestAuthenticator_AnyOfRequest(t *testing.T) {
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		var body hasprivileges.Request
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, hasprivileges.Request{
			Application: []types.ApplicationPrivilegesCheck{{
				Application: "base",
				Privileges:  []string{"use"},
				Resources:   []string{"*"},
			}, {
				Application: "apm",
				Privileges:  []string{"event:write"},
				Resources:   []string{"-"},
			}, {
				Application: "streams",
				Privileges:  []string{"write"},
				Resources:   []string{"source:my-source"},
			}},
		}, body)
		assert.NoError(t, json.NewEncoder(w).Encode(hasprivileges.Response{Username: user}))
	})
	config := createDefaultConfig().(*Config)
	config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
		Application: "base",
		Privileges:  []string{"use"},
		Resources:   []string{"*"},
	}}
	config.AnyOf = apmOrDynamicSource()
	config.Cache.KeyMetadata = []string{"X-Source-Id"}
	authenticator := newTestAuthenticator(t, srv, config)
	// The response grants none of the requested privileges.
	err := authenticateWithMetadata(authenticator, map[string][]string{"X-Source-Id": {"my-source"}})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestAuthenticator_AnyOfDynamicResources(t *testing.T) {
	for _, tc := range []struct {
		name      string
		grants    []string
		metadata  map[string][]string
		wantCode  codes.Code
		wantErr   string
		wantCalls int
	}{{
		name:      "every value granted",
		grants:    []string{"streams/source:a/write", "streams/source:b/write"},
		metadata:  map[string][]string{"X-Source-Id": {"a", "b"}},
		wantCalls: 1,
	}, {
		// An alternative is satisfied only if every resolved resource is granted.
		name:      "one value granted",
		grants:    []string{"streams/source:a/write"},
		metadata:  map[string][]string{"X-Source-Id": {"a", "b"}},
		wantCode:  codes.PermissionDenied,
		wantCalls: 1,
	}, {
		// The Streams alternative needs X-Source-Id, so it is not
		// satisfied; the apm alternative still is.
		name:      "missing metadata",
		grants:    []string{"apm/-/event:write"},
		wantCalls: 1,
	}, {
		name:      "missing metadata without the other alternative",
		grants:    []string{"streams/source:_default_/write"},
		wantCode:  codes.PermissionDenied,
		wantCalls: 1,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, tc.grants...))
			config := createDefaultConfig().(*Config)
			config.AnyOf = apmOrDynamicSource()
			config.Cache.KeyMetadata = []string{"X-Source-Id"}
			authenticator := newTestAuthenticator(t, srv, config)
			err := authenticateWithMetadata(authenticator, tc.metadata)
			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
			} else {
				assert.Equal(t, tc.wantCode, status.Code(err))
			}
			assert.Equal(t, tc.wantCalls, calls)
		})
	}
}

func TestAuthenticator_AnyOfCacheScopedByKeyMetadata(t *testing.T) {
	var calls int
	// Elasticsearch never sees the target, so the test changes the grants
	// between targets. Each HTTP round trip orders these writes before the
	// handler reads them.
	grants := []string{"apm/-/event:write"}
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		newGrantingHasPrivilegesHandler(t, &calls, grants...)(w, r)
	})
	config := createDefaultConfig().(*Config)
	config.AnyOf = apmOrDefaultSource()
	config.Cache.KeyMetadata = []string{"X-Target-Id"}
	authenticator := newTestAuthenticator(t, srv, config)
	authenticate := func(target string) error {
		return authenticateWithMetadata(authenticator, map[string][]string{"X-Target-Id": {target}})
	}

	require.NoError(t, authenticate("t1"))
	assert.Equal(t, 1, calls)

	// The same API Key on another target must be checked again, not served
	// from t1's cached decision.
	grants = nil
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("t2")))
	assert.Equal(t, 2, calls)

	// Each target keeps its own decision.
	assert.NoError(t, authenticate("t1"))
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("t2")))
	assert.Equal(t, 2, calls)
}

func TestAuthenticator_AnyOfMissingMetadataRequest(t *testing.T) {
	// Only the alternatives that resolve are sent to Elasticsearch.
	srv := newMockElasticsearch(t, func(w http.ResponseWriter, r *http.Request) {
		var body hasprivileges.Request
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, hasprivileges.Request{
			Application: []types.ApplicationPrivilegesCheck{{
				Application: "apm",
				Privileges:  []string{"event:write"},
				Resources:   []string{"-"},
			}},
		}, body)
		assert.NoError(t, json.NewEncoder(w).Encode(hasprivileges.Response{Username: user, HasAllRequested: true}))
	})
	config := createDefaultConfig().(*Config)
	config.AnyOf = apmOrDynamicSource()
	config.Cache.KeyMetadata = []string{"X-Source-Id"}
	authenticator := newTestAuthenticator(t, srv, config)
	assert.NoError(t, authenticateWithMetadata(authenticator, nil))
}

func TestAuthenticator_AnyOfNoAlternativeApplies(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls))
	config := createDefaultConfig().(*Config)
	config.AnyOf = []PrivilegeSetConfig{{
		ApplicationPrivileges: []ApplicationPrivilegesConfig{{
			Application:      "streams",
			Privileges:       []string{"write"},
			DynamicResources: []DynamicResource{{Metadata: "X-Source-Id", Format: "source:%s"}},
		}},
	}}
	config.Cache.KeyMetadata = []string{"X-Source-Id"}
	authenticator := newTestAuthenticator(t, srv, config)
	authenticate := func(secret string) error {
		_, err := authenticator.Authenticate(context.Background(), map[string][]string{
			"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:"+secret))},
		})
		return err
	}

	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("wrong")))
	// The denial is not cached: Elasticsearch never verified the first
	// secret, so another secret for the same ID must not hit its entry
	// (which would fail as Unauthenticated).
	assert.Equal(t, codes.PermissionDenied, status.Code(authenticate("secret")))
	assert.Equal(t, 0, calls)
}

func TestAuthenticator_AnyOfMissingMetadataCacheKey(t *testing.T) {
	var calls int
	srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "apm/-/event:write"))
	config := createDefaultConfig().(*Config)
	config.AnyOf = apmOrDynamicSource()
	config.Cache.KeyMetadata = []string{"X-Source-Id"}
	authenticator := newTestAuthenticator(t, srv, config)

	require.NoError(t, authenticateWithMetadata(authenticator, nil))
	require.NoError(t, authenticateWithMetadata(authenticator, nil))
	assert.Equal(t, 1, calls)

	// A decision made without X-Source-Id must not be reused for a request
	// that has it, including a value that looks like the absent marker:
	// each one is checked again.
	for _, value := range []string{"a", "-", ""} {
		calls = 0
		require.NoError(t, authenticateWithMetadata(authenticator, map[string][]string{"X-Source-Id": {value}}))
		assert.Equal(t, 1, calls, "value %q", value)
	}
}

func TestAuthenticator_AnyOfRequiredMetadataStillRequired(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config func(*Config)
	}{{
		// A key also used by application_privileges cannot be skipped.
		name: "application_privileges dynamic resource",
		config: func(config *Config) {
			config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
				Application:      "base",
				Privileges:       []string{"use"},
				DynamicResources: []DynamicResource{{Metadata: "X-Source-Id", Format: "%s"}},
			}}
		},
	}, {
		// A key used by no dynamic resource partitions the cache.
		name: "partitioning key",
		config: func(config *Config) {
			config.Cache.KeyMetadata = append(config.Cache.KeyMetadata, "X-Target-Id")
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			var calls int
			srv := newMockElasticsearch(t, newGrantingHasPrivilegesHandler(t, &calls, "apm/-/event:write"))
			config := createDefaultConfig().(*Config)
			config.AnyOf = apmOrDynamicSource()
			config.Cache.KeyMetadata = []string{"X-Source-Id"}
			tc.config(config)
			authenticator := newTestAuthenticator(t, srv, config)
			err := authenticateWithMetadata(authenticator, nil)
			assert.ErrorContains(t, err, "error computing cache key: missing client metadata")
			assert.Equal(t, 0, calls)
		})
	}
}

func BenchmarkAuthenticator(b *testing.B) {
	for _, iters := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("iters_%d", iters), func(b *testing.B) {
			srv := newMockElasticsearch(b, newCannedHasPrivilegesHandler(successfulResponse))
			config := createDefaultConfig().(*Config)
			config.Cache.PBKDF2Iterations = iters
			authenticator := newTestAuthenticator(b, srv, config)

			ctx := context.Background()
			headers := map[string][]string{
				"Authorization": {
					"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret")),
				},
			}
			for range b.N {
				if _, err := authenticator.Authenticate(ctx, headers); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func newTestAuthenticator(t testing.TB, srv *httptest.Server, config *Config) *authenticator {
	config.ClientConfig.Endpoint = srv.URL
	auth, err := newAuthenticator(config, extensiontest.NewNopSettings(metadata.Type))
	require.NoError(t, err)

	err = auth.Start(context.Background(), componenttest.NewNopHost())
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, auth.Shutdown(context.Background()))
	})
	return auth
}

func newMockElasticsearch(t testing.TB, handleHasPrivileges http.HandlerFunc) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/_security/user/_has_privileges", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		handleHasPrivileges.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func newCannedHasPrivilegesHandler(response hasprivileges.Response) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewEncoder(w).Encode(response); err != nil {
			panic(err)
		}
	})
}

func newCannedErrorHandler(response types.ElasticsearchError) http.HandlerFunc {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(response.Status)
		if err := json.NewEncoder(w).Encode(response); err != nil {
			panic(err)
		}
	})
}

// newGrantingHasPrivilegesHandler simulates Elasticsearch: it reports each
// requested privilege as granted if it appears in grants (formatted as
// "application/resource/privilege"), and counts requests.
func newGrantingHasPrivilegesHandler(t testing.TB, calls *int, grants ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		*calls++
		var body hasprivileges.Request
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		resp := hasprivileges.Response{
			Application:     types.ApplicationsPrivileges{},
			Username:        user,
			HasAllRequested: true,
		}
		for _, check := range body.Application {
			resources := resp.Application[check.Application]
			if resources == nil {
				resources = types.ResourcePrivileges{}
				resp.Application[check.Application] = resources
			}
			for _, resource := range check.Resources {
				if resources[resource] == nil {
					resources[resource] = types.Privileges{}
				}
				for _, privilege := range check.Privileges {
					granted := slices.Contains(grants, check.Application+"/"+resource+"/"+privilege)
					resources[resource][privilege] = granted
					resp.HasAllRequested = resp.HasAllRequested && granted
				}
			}
		}
		assert.NoError(t, json.NewEncoder(w).Encode(resp))
	}
}

// authenticateWithMetadata authenticates the API Key "id:secret" with the
// given client metadata.
func authenticateWithMetadata(a *authenticator, metadata map[string][]string) error {
	ctx := client.NewContext(context.Background(), client.Info{
		Metadata: client.NewMetadata(metadata),
	})
	_, err := a.Authenticate(ctx, map[string][]string{
		"Authorization": {"ApiKey " + base64.StdEncoding.EncodeToString([]byte("id:secret"))},
	})
	return err
}

// apmOrDefaultSource returns any_of alternatives accepting the APM event:write
// privilege or the Streams write privilege on the default source.
func apmOrDefaultSource() []PrivilegeSetConfig {
	return apmOr(ApplicationPrivilegesConfig{
		Application: "streams",
		Privileges:  []string{"write"},
		Resources:   []string{"source:_default_"},
	})
}

// apmOrDynamicSource returns any_of alternatives accepting the APM event:write
// privilege or the Streams write privilege on the source named by the
// X-Source-Id metadata.
func apmOrDynamicSource() []PrivilegeSetConfig {
	return apmOr(ApplicationPrivilegesConfig{
		Application: "streams",
		Privileges:  []string{"write"},
		DynamicResources: []DynamicResource{{
			Metadata: "X-Source-Id",
			Format:   "source:%s",
		}},
	})
}

func apmOr(streams ApplicationPrivilegesConfig) []PrivilegeSetConfig {
	return []PrivilegeSetConfig{{
		ApplicationPrivileges: []ApplicationPrivilegesConfig{{
			Application: "apm",
			Privileges:  []string{"event:write"},
			Resources:   []string{"-"},
		}},
	}, {
		ApplicationPrivileges: []ApplicationPrivilegesConfig{streams},
	}}
}
