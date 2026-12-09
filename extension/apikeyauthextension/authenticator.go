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

package apikeyauthextension // import "github.com/elastic/opentelemetry-collector-components/extension/apikeyauthextension"

import (
	"context"
	"crypto/rand"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/fnv"
	mathrand "math/rand/v2"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/client"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/extension/extensionauth"
	"golang.org/x/crypto/pbkdf2"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/elastic/opentelemetry-collector-components/extension/apikeyauthextension/internal/metadata"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/typedapi/security/hasprivileges"
	"github.com/elastic/go-elasticsearch/v8/typedapi/types"
	"github.com/elastic/go-freelru"
)

const (
	// APIKeyIDAttribute is the client.AuthData attribute for the API key ID.
	APIKeyIDAttribute = "api_key"
	// UsernameAttribute is the client.AuthData attribute for the authenticated username.
	UsernameAttribute = "username"
	// MatchedPrivilegeSetIDsAttribute contains the IDs of all granted any_of
	// entries, in config order. It is present on successful authentication
	// when the alternatives have IDs.
	MatchedPrivilegeSetIDsAttribute = "matched_privilege_set_ids"

	// elasticsearchAuthHeader and elasticsearchAuthScheme are the header and
	// scheme used to send the API Key to Elasticsearch, regardless of how the
	// client sent it to the collector.
	elasticsearchAuthHeader = "Authorization"
	elasticsearchAuthScheme = "ApiKey"
)

var (
	errAuthorizationHeaderInvalid = errors.New("invalid API Key")
	errHasPrivilegesTimeout       = errors.New("has privileges request timed out")
	errPrivilegesDenied           = errors.New("required privilege checks were not satisfied")

	_ client.AuthData      = (*authData)(nil)
	_ extensionauth.Server = (*authenticator)(nil)
)

// metadataValidationError represents a client error related to metadata validation
// for dynamic resources. This is used to distinguish client errors from server errors.
// errNoAlternative is returned when any_of is configured but no entry can be
// checked, because each one needs client metadata the request does not have.
var errNoAlternative = errors.New("no any_of privilege set applies to the request")

type metadataValidationError struct {
	message string
}

func (e *metadataValidationError) Error() string {
	return e.message
}

type retryableOverloadError struct {
	cause error
}

func (e retryableOverloadError) Error() string { return e.cause.Error() }

func (e retryableOverloadError) Unwrap() error { return e.cause }

type parentCanceledError struct {
	cause error
}

func (e parentCanceledError) Error() string { return e.cause.Error() }

func (e parentCanceledError) Unwrap() error { return e.cause }

type cacheEntry struct {
	// key holds the PBKDF2 hashed value of the API Key.
	// This is used to ensure that the key is not stored in
	// plaintext while protecting against API Key collisions.
	key []byte

	err  error
	data *authData
}

type authData struct {
	username               string
	apiKeyID               string
	matchedPrivilegeSetIDs []string
}

func (a *authData) GetAttribute(name string) any {
	switch name {
	case APIKeyIDAttribute:
		return a.apiKeyID
	case UsernameAttribute:
		return a.username
	case MatchedPrivilegeSetIDsAttribute:
		if len(a.matchedPrivilegeSetIDs) == 0 {
			return nil
		}
		return slices.Clone(a.matchedPrivilegeSetIDs)
	default:
		return nil
	}
}

func (a *authData) GetAttributeNames() []string {
	names := []string{UsernameAttribute, APIKeyIDAttribute}
	if len(a.matchedPrivilegeSetIDs) != 0 {
		names = append(names, MatchedPrivilegeSetIDsAttribute)
	}
	return names
}

type authenticator struct {
	config            *Config
	telemetrySettings component.TelemetrySettings
	userAgent         string

	esClient *elasticsearch.TypedClient
	cache    freelru.Cache[string, *cacheEntry]
	salt     [16]byte // used for deriving keys from API Keys

	// optionalKeyMetadata holds the cache.key_metadata keys that only any_of
	// dynamic resources use. A request may omit them: the entries that need
	// them are not satisfied, and the cache key records the key as absent.
	optionalKeyMetadata map[string]bool
}

func newAuthenticator(cfg *Config, set extension.Settings) (*authenticator, error) {
	cache, err := freelru.NewSharded[string, *cacheEntry](cfg.Cache.Capacity, func(key string) uint32 {
		h := fnv.New32a()
		h.Write([]byte(key))
		return h.Sum32()
	})
	if err != nil {
		return nil, err
	}
	cache.SetLifetime(cfg.Cache.TTL)

	userAgent := fmt.Sprintf(
		"%s/%s (%s/%s)",
		set.BuildInfo.Description,
		set.BuildInfo.Version,
		runtime.GOOS,
		runtime.GOARCH,
	)

	authenticator := &authenticator{
		config:              cfg,
		telemetrySettings:   set.TelemetrySettings,
		userAgent:           userAgent,
		cache:               cache,
		optionalKeyMetadata: optionalKeyMetadata(cfg),
	}
	if _, err := rand.Read(authenticator.salt[:]); err != nil {
		return nil, err
	}
	return authenticator, nil
}

func (a *authenticator) Start(ctx context.Context, host component.Host) error {
	httpClient, err := a.config.ClientConfig.ToClient(ctx, host.GetExtensions(), a.telemetrySettings)
	if err != nil {
		return err
	}
	esRetry := a.config.effectiveElasticsearchRetry()
	esClient, err := elasticsearch.NewTypedClient(elasticsearch.Config{
		Addresses: []string{a.config.ClientConfig.Endpoint},
		Header: map[string][]string{
			"User-Agent": {a.userAgent},
		},
		Transport: httpClient.Transport,
		RetryOnStatus: []int{
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout,
			http.StatusTooManyRequests,
		},
		MaxRetries:   esRetry.MaxRetries,
		DisableRetry: !esRetry.Enabled,
		RetryBackoff: retryBackoff(esRetry),
		Instrumentation: elasticsearch.NewOpenTelemetryInstrumentation(
			a.telemetrySettings.TracerProvider, false,
		),
	})
	if err != nil {
		return err
	}
	a.esClient = esClient
	return nil
}

// retryBackoff returns an exponential backoff with equal jitter
// compatible with go-elasticsearch's RetryBackoff field.
// Returns nil when retries are disabled, which tells the ES client to skip backoff delays.
func retryBackoff(cfg RetryConfig) func(int) time.Duration {
	if !cfg.Enabled {
		return nil
	}

	return func(attempts int) time.Duration {
		next := cfg.InitialInterval << (attempts - 1) // cfg.InitialInterval * 2 ^ (attempts - 1)
		if next <= 0 || next > cfg.MaxInterval {      // guard against overflow
			next = cfg.MaxInterval
		}
		nextWithJitter := next/2 + time.Duration(mathrand.Float64()*float64(next/2))
		return nextWithJitter
	}
}

func (a *authenticator) Shutdown(ctx context.Context) error {
	a.cache.Purge()
	return nil
}

// parseAuthorizationHeader checks that the configured header follows the expected format,
// and returns the canonical Authorization header value and the API Key ID.
func (a *authenticator) parseAuthorizationHeader(headers map[string][]string) (string, string, error) {
	header, scheme := a.config.Header, a.config.Scheme
	orig, ok := getHeader(headers, header, strings.ToLower(header))
	if !ok {
		return "", "", fmt.Errorf("missing header %q, expected %q", header, strings.TrimSpace(scheme+" <value>"))
	}

	orig = strings.TrimSpace(orig)

	// The expected format of the header is, by default:
	//
	//     Authorization: ApiKey base64(ID:APIKey)
	//
	// The scheme name is matched case-insensitively per RFC 7235.
	// If no scheme is configured, the header holds base64(ID:APIKey) alone.
	encoded := orig
	if scheme != "" {
		gotScheme, rest, found := strings.Cut(orig, " ")
		if !found || !strings.EqualFold(gotScheme, scheme) {
			return "", "", fmt.Errorf("%q prefix not found, expected %q <value>", scheme, scheme)
		}
		encoded = rest
	}

	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", "", err
	}
	id, _, ok := strings.Cut(string(decoded), ":")
	if !ok {
		return "", "", errAuthorizationHeaderInvalid
	}

	// Normalize equivalent representations before forwarding the header and deriving
	// the cache fingerprint. Otherwise, scheme casing is mistaken for a colliding
	// API key secret when another representation has already populated the cache.
	return elasticsearchAuthScheme + " " + base64.StdEncoding.EncodeToString(decoded), id, nil
}

func getHeader(headers map[string][]string, titlecase, lowercase string) (string, bool) {
	values, ok := headers[titlecase]
	if !ok {
		values, ok = headers[lowercase]
		if !ok {
			for k, v := range headers {
				if strings.EqualFold(k, lowercase) {
					values = v
					break
				}
			}
		}
	}
	if len(values) != 0 {
		return values[0], true
	}
	return "", false
}

type privilegeAlternative struct {
	id     string
	checks []types.ApplicationPrivilegesCheck
}

// checkPrivileges verifies the API key in one Elasticsearch request.
func (a *authenticator) checkPrivileges(ctx context.Context, authHeaderValue string) (*authData, error) {
	clientMetadata := client.FromContext(ctx).Metadata
	required, err := privilegeChecks(clientMetadata, a.config.ApplicationPrivileges)
	if err != nil {
		return nil, err
	}
	// Request the required and alternative privileges together, so any_of
	// costs no additional round trips. An alternative whose dynamic resources
	// need missing metadata cannot be granted, so it is left out.
	alternatives := make([]privilegeAlternative, 0, len(a.config.AnyOf))
	n := len(required)
	for _, set := range a.config.AnyOf {
		checks, err := privilegeChecks(clientMetadata, set.ApplicationPrivileges)
		if err != nil {
			var metadataErr *metadataValidationError
			if errors.As(err, &metadataErr) {
				continue
			}
			return nil, err
		}
		alternatives = append(alternatives, privilegeAlternative{id: set.ID, checks: checks})
		n += len(checks)
	}
	if len(a.config.AnyOf) != 0 && len(alternatives) == 0 {
		return nil, errNoAlternative
	}
	applications := make([]types.ApplicationPrivilegesCheck, 0, n)
	applications = append(applications, required...)
	for _, alternative := range alternatives {
		applications = append(applications, alternative.checks...)
	}
	req := a.esClient.Security.HasPrivileges()
	req.Header(elasticsearchAuthHeader, authHeaderValue)
	req.Request(&hasprivileges.Request{Application: applications})
	privCtx := ctx
	cancel := func() {}
	if a.config.ClientConfig.Timeout > 0 {
		privCtx, cancel = context.WithTimeoutCause(ctx, a.config.ClientConfig.Timeout,
			errHasPrivilegesTimeout,
		)
	}
	defer cancel()

	resp, err := req.Do(privCtx)
	if err != nil {
		if errors.Is(context.Cause(privCtx), errHasPrivilegesTimeout) {
			// Wrap the error in a retryable overload error to signal the
			// caller that the request should be retried.
			err = retryableOverloadError{cause: err}
		} else if errors.Is(ctx.Err(), context.Canceled) {
			err = parentCanceledError{cause: err}
		}
		return nil, err
	}
	return evaluatePrivileges(resp, required, alternatives)
}

// evaluatePrivileges resolves the authorization decision and records the
// matching alternatives that have IDs.
func evaluatePrivileges(resp *hasprivileges.Response, required []types.ApplicationPrivilegesCheck, alternatives []privilegeAlternative) (*authData, error) {
	data := &authData{username: resp.Username}
	if resp.HasAllRequested {
		// The aggregate flag covers only the alternatives sent to Elasticsearch.
		for _, alternative := range alternatives {
			if alternative.id != "" {
				data.matchedPrivilegeSetIDs = append(data.matchedPrivilegeSetIDs, alternative.id)
			}
		}
		return data, nil
	}

	if len(alternatives) == 0 || !allGranted(resp.Application, required) {
		return nil, errPrivilegesDenied
	}
	for _, alternative := range alternatives {
		if !allGranted(resp.Application, alternative.checks) {
			continue
		}
		// Existing configurations without IDs only need the allow decision.
		if alternative.id == "" {
			return data, nil
		}
		data.matchedPrivilegeSetIDs = append(data.matchedPrivilegeSetIDs, alternative.id)
	}
	if len(data.matchedPrivilegeSetIDs) == 0 {
		return nil, errPrivilegesDenied
	}
	return data, nil
}

// privilegeChecks builds the _has_privileges checks for the given application
// privileges, resolving dynamic resources from client metadata.
func privilegeChecks(clientMetadata client.Metadata, apps []ApplicationPrivilegesConfig) ([]types.ApplicationPrivilegesCheck, error) {
	applications := make([]types.ApplicationPrivilegesCheck, len(apps))
	for i, app := range apps {
		// Start with static resources
		resources := make([]string, len(app.Resources))
		copy(resources, app.Resources)

		// Add dynamic resources from client metadata
		for _, dr := range app.DynamicResources {
			values := clientMetadata.Get(dr.Metadata)
			if len(values) == 0 {
				return nil, &metadataValidationError{
					message: fmt.Sprintf("missing client metadata %q required for dynamic resource", dr.Metadata),
				}
			}
			for _, value := range values {
				resources = append(resources, fmt.Sprintf(dr.Format, value))
			}
		}

		applications[i] = types.ApplicationPrivilegesCheck{
			Application: app.Application,
			Privileges:  app.Privileges,
			Resources:   resources,
		}
	}
	return applications, nil
}

// allGranted reports whether the _has_privileges result grants every privilege
// on every resource of the given checks. Entries missing from the result are
// treated as not granted.
func allGranted(result types.ApplicationsPrivileges, checks []types.ApplicationPrivilegesCheck) bool {
	for _, check := range checks {
		for _, resource := range check.Resources {
			for _, privilege := range check.Privileges {
				if !result[check.Application][resource][privilege] {
					return false
				}
			}
		}
	}
	return true
}

// optionalKeyMetadata returns the cache.key_metadata keys used only by any_of
// dynamic resources. Keys used by application_privileges, or by no dynamic
// resource (for example to partition the cache), stay required.
func optionalKeyMetadata(cfg *Config) map[string]bool {
	optional := make(map[string]bool)
	for _, set := range cfg.AnyOf {
		for _, app := range set.ApplicationPrivileges {
			for _, dr := range app.DynamicResources {
				optional[dr.Metadata] = true
			}
		}
	}
	for _, app := range cfg.ApplicationPrivileges {
		for _, dr := range app.DynamicResources {
			delete(optional, dr.Metadata)
		}
	}
	return optional
}

// getCacheKey computes a cache key for the given API Key ID and headers.
func (a *authenticator) getCacheKey(ctx context.Context, id string, headers map[string][]string) (string, error) {
	var clientMetadata client.Metadata
	if len(a.config.Cache.KeyMetadata) != 0 {
		clientMetadata = client.FromContext(ctx).Metadata
	}
	// Quote every component, so a space inside the ID or a header value
	// cannot make two different requests share a key.
	key := strconv.AppendQuote(nil, id)
	for _, header := range a.config.Cache.KeyHeaders {
		value, ok := getHeader(headers, header, strings.ToLower(header))
		if !ok {
			return "", fmt.Errorf("error computing cache key: missing header %q", header)
		}
		key = append(key, ' ')
		key = strconv.AppendQuote(key, value)
	}
	for _, metadataKey := range a.config.Cache.KeyMetadata {
		values := clientMetadata.Get(metadataKey)
		if len(values) == 0 {
			if !a.optionalKeyMetadata[metadataKey] {
				return "", fmt.Errorf("error computing cache key: missing client metadata %q", metadataKey)
			}
			// Unquoted, so it cannot match any value list.
			key = append(key, " -"...)
			continue
		}
		// Dynamic resources check every metadata value, so the key must
		// include every value: a decision for [a] must not be reused for
		// [a, b].
		key = append(key, " ["...)
		for i, value := range values {
			if i > 0 {
				key = append(key, ' ')
			}
			key = strconv.AppendQuote(key, value)
		}
		key = append(key, ']')
	}
	return string(key), nil
}

// Authenticate validates the API Key in the configured header,
// passing it to Elasticsearch for checking privileges.
//
// Callers can use status.FromError(err) to get the status code
// and message from the returned error. If no status.Status is returned,
// the error should be considered an internal error.
func (a *authenticator) Authenticate(ctx context.Context, headers map[string][]string) (context.Context, error) {
	authHeaderValue, id, err := a.parseAuthorizationHeader(headers)
	if err != nil {
		detailedErr := errorWithDetails(status.New(
			codes.Unauthenticated,
			err.Error(),
		), "unknown", 0)
		return ctx, detailedErr
	}

	retryDelay := time.Duration(0)
	if a.config.ClientRetry.Enabled {
		retryDelay = a.config.ClientRetry.RetryDelay
	}

	cacheKey, err := a.getCacheKey(ctx, id, headers)
	if err != nil {
		return ctx, err
	}

	derivedKey := pbkdf2.Key(
		[]byte(authHeaderValue),
		a.salt[:],
		a.config.Cache.PBKDF2Iterations,
		32, // key length
		sha512.New,
	)
	if cacheEntry, ok := a.cache.Get(cacheKey); ok {
		if subtle.ConstantTimeCompare(cacheEntry.key, derivedKey) == 0 {
			// Client has specified an API Key with a colliding ID,
			// but whose secret component does not match the one in
			// the cache.
			detailedErr := errorWithDetails(status.New(
				codes.Unauthenticated,
				"unauthorized",
			), id, 0)
			return ctx, detailedErr
		}
		if cacheEntry.err != nil {
			return ctx, cacheEntry.err
		}
		return newCtxWithAuthData(ctx, cacheEntry.data), nil
	}

	data, err := a.checkPrivileges(ctx, authHeaderValue)
	if err != nil {
		if errors.Is(err, errPrivilegesDenied) {
			cacheEntry := &cacheEntry{
				key: derivedKey,
				err: errorWithDetails(
					status.New(
						codes.PermissionDenied,
						"unauthorized",
					), id, 0),
			}
			a.cache.Add(cacheKey, cacheEntry)
			return ctx, cacheEntry.err
		}

		if isRetryableOverloadError(err) {
			return ctx, errorWithDetails(status.New(
				codes.ResourceExhausted, "failed to check privileges",
			), id, retryDelay)
		}

		var canceledErr parentCanceledError
		if errors.As(err, &canceledErr) {
			return ctx, status.Error(codes.Canceled, "request canceled")
		}

		var elasticsearchErr *types.ElasticsearchError
		if errors.As(err, &elasticsearchErr) {
			switch elasticsearchErr.Status {
			case http.StatusUnauthorized, http.StatusForbidden:
				return ctx, status.Error(codes.Unauthenticated, err.Error())
			case http.StatusTooManyRequests, http.StatusGatewayTimeout, http.StatusBadGateway, http.StatusServiceUnavailable:
				// 502/503/504/429 are transient ES overload/unavailability errors (retried by the ES client when enabled);
				// surface as backpressure so callers throttle+retry
				return ctx, errorWithDetails(status.New(
					codes.ResourceExhausted, "failed to check privileges",
				), id, retryDelay)
			case http.StatusNotFound:
				// Not cached: a 404 may be transient (e.g. a deployment that is
				// temporarily unavailable) and could recover.
				return ctx, errorWithDetails(
					status.New(
						codes.NotFound,
						fmt.Sprintf("resource not found: %v", err),
					), id, 0)
			case http.StatusGone:
				// Cached like PermissionDenied: 410 Gone is permanent — the
				// deployment has been deleted and will not return. Caching
				// prevents repeated _has_privileges calls to a gone cluster
				// while the routing layer's positive cache is still live.
				goneErr := errorWithDetails(
					status.New(
						codes.NotFound,
						fmt.Sprintf("resource not found: %v", err),
					), id, 0)
				a.cache.Add(cacheKey, &cacheEntry{key: derivedKey, err: goneErr})
				return ctx, goneErr
			default:
				return ctx, status.Errorf(codes.Internal, "error checking privileges: %v", err)
			}
		}
		if errors.Is(err, errNoAlternative) {
			// Not cached: Elasticsearch was not called, so the API Key
			// was not verified, and a cached entry would hold an
			// unverified secret for this key ID.
			return ctx, errorWithDetails(status.New(
				codes.PermissionDenied, "unauthorized",
			), id, 0)
		}
		// Check if this is a metadata validation error (client error)
		var metadataErr *metadataValidationError
		if errors.As(err, &metadataErr) {
			return ctx,
				errorWithDetails(
					status.New(
						codes.InvalidArgument,
						metadataErr.Error(),
					), id, 0)
		}
		// Assume it's a retryable server error
		return ctx, errorWithDetails(
			status.New(
				codes.Unavailable,
				fmt.Sprintf("server error: %s", err.Error()),
			), id, retryDelay)
	}
	data.apiKeyID = id
	cacheEntry := &cacheEntry{key: derivedKey, data: data}
	a.cache.Add(cacheKey, cacheEntry)
	return newCtxWithAuthData(ctx, cacheEntry.data), nil
}

func isRetryableOverloadError(err error) bool {
	var overloadErr retryableOverloadError
	return errors.As(err, &overloadErr)
}

func newCtxWithAuthData(ctx context.Context, authData *authData) context.Context {
	clientInfo := client.FromContext(ctx)
	clientInfo.Auth = authData
	return client.NewContext(ctx, clientInfo)
}

// errorWithDetails returns a gRPC status error that includes ErrorInfo (always)
// and RetryInfo (when retryDelay is positive). ErrorInfo metadata includes
// "component" and "api_key".
func errorWithDetails(st *status.Status, id string, retryDelay time.Duration) error {
	var details []protoadapt.MessageV1
	details = append(details, &errdetails.ErrorInfo{
		Domain: "ingest.elastic.co",
		Metadata: map[string]string{
			"component": metadata.Type.String(),
			"api_key":   id,
		},
	})
	if retryDelay > 0 {
		details = append(details, &errdetails.RetryInfo{
			RetryDelay: durationpb.New(retryDelay),
		})
	}
	if detailedSt, stErr := st.WithDetails(details...); stErr == nil {
		return detailedSt.Err()
	}
	return st.Err()
}
