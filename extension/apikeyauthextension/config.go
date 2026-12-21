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
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/confmap"
)

const (
	// defaultHeader is the header that holds the API Key by default.
	defaultHeader = "Authorization"

	// defaultScheme is the authentication scheme that precedes the API Key
	// by default.
	defaultScheme = "ApiKey"
)

var privilegeSetIDPattern = regexp.MustCompile(`^[a-z0-9_]+$`)

var defaultElasticsearchRetryConfig = RetryConfig{
	Enabled:         true,
	MaxRetries:      3,
	InitialInterval: 100 * time.Millisecond,
	MaxInterval:     5 * time.Second,
}

type Config struct {
	// ClientConfig configures the outbound Elasticsearch HTTP client.
	// In this extension, timeout > 0 bounds the privilege-check request.
	ClientConfig confighttp.ClientConfig `mapstructure:",squash"`

	// Header is the request header that holds the API Key.
	// Defaults to "Authorization".
	Header string `mapstructure:"header"`

	// Scheme is the authentication scheme that precedes the API Key in
	// the header, matched case-insensitively. Defaults to "ApiKey".
	// If empty, the header value is the raw API Key.
	Scheme string `mapstructure:"scheme"`

	// ApplicationPrivileges defines the application privileges
	// that are queried when verifying API Keys.
	ApplicationPrivileges []ApplicationPrivilegesConfig `mapstructure:"application_privileges,omitempty"`

	// AnyOf defines alternative sets of application privileges. When
	// non-empty, an API Key is valid only if it has all ApplicationPrivileges
	// and all privileges of at least one AnyOf entry. Every privilege is
	// checked with a single _has_privileges request. Set an ID on every
	// entry to expose match attribution. Omit all IDs to keep existing
	// any_of configurations compatible.
	//
	// An AnyOf entry whose dynamic resources need metadata the request does
	// not have is not satisfied; the other entries are still checked. If no
	// entry can be checked, the request is denied without calling
	// Elasticsearch.
	AnyOf []PrivilegeSetConfig `mapstructure:"any_of,omitempty"`

	// Cache holds configuration related to caching
	// API Key verification results.
	Cache CacheConfig `mapstructure:"cache"`

	// Deprecated: retry is now elasticsearch_retry.
	Retry RetryConfig `mapstructure:"retry"`

	// ElasticsearchRetry controls the retry behavior for Elasticsearch requests.
	// Fields map directly to go-elasticsearch's native retry options.
	ElasticsearchRetry RetryConfig `mapstructure:"elasticsearch_retry"`

	// ClientRetry controls gRPC RetryInfo details returned to callers.
	// This is a hint for retrying the overall request, not Elasticsearch request retries.
	ClientRetry ClientRetryConfig `mapstructure:"client_retry"`
}

// effectiveElasticsearchRetry returns the retry config for Elasticsearch
// requests. elasticsearch_retry takes precedence over the deprecated retry key.
func (cfg *Config) effectiveElasticsearchRetry() RetryConfig {
	legacy := cfg.Retry
	preferred := cfg.ElasticsearchRetry

	legacyUnset := legacy == defaultElasticsearchRetryConfig
	preferredUnset := preferred == defaultElasticsearchRetryConfig

	switch {
	case !preferredUnset:
		return preferred
	case !legacyUnset:
		return legacy
	default:
		// Both default, just return preferred
		return preferred
	}
}

type RetryConfig struct {
	// Enabled toggles request retries on transient server errors (502, 503, 504).
	Enabled bool `mapstructure:"enabled"`

	// MaxRetries is the maximum number of retry attempts per request.
	MaxRetries int `mapstructure:"max_retries"`

	// InitialInterval is the delay before the first retry.
	// Subsequent retries double this value up to MaxInterval.
	InitialInterval time.Duration `mapstructure:"initial_interval"`

	// MaxInterval caps the exponential backoff between retries.
	MaxInterval time.Duration `mapstructure:"max_interval"`
}

type ClientRetryConfig struct {
	// Enabled controls whether RetryInfo details are attached to returned errors.
	Enabled bool `mapstructure:"enabled"`

	// RetryDelay is the duration returned in google.rpc.RetryInfo.
	RetryDelay time.Duration `mapstructure:"retry_delay"`
}

type ApplicationPrivilegesConfig struct {
	// Application holds the name of the application for which
	// privileges are defined, e.g. "apm".
	Application string `mapstructure:"application"`

	// Privileges holds the list of application-specific privileges
	// that the API Key must have to be considered valid.
	Privileges []string `mapstructure:"privileges"`

	// Resources holds the list of application-specific resources
	// that the API Key must have access to to be considered valid.
	Resources []string `mapstructure:"resources"`

	// DynamicResources holds the list of dynamic resources that are
	// extracted from client metadata at runtime and combined with
	// static Resources.
	//
	// If there are multiple metadata values for a given dynamic
	// resource, then multiple resources will be generated.
	DynamicResources []DynamicResource `mapstructure:"dynamic_resources,omitempty"`
}

// PrivilegeSetConfig defines one alternative set of application privileges.
type PrivilegeSetConfig struct {
	// ID identifies this alternative in the authentication result. It must
	// be unique within the authenticator and match [a-z0-9_]+.
	ID string `mapstructure:"id,omitempty"`

	// ApplicationPrivileges holds the application privileges that must
	// all be granted for this alternative to be satisfied.
	ApplicationPrivileges []ApplicationPrivilegesConfig `mapstructure:"application_privileges"`
}

// Validate validates the ApplicationPrivilegesConfig. Elasticsearch rejects
// a privilege check without an application, privileges or resources.
func (cfg *ApplicationPrivilegesConfig) Validate() error {
	switch {
	case cfg.Application == "":
		return errors.New("application must be non-empty")
	case len(cfg.Privileges) == 0:
		return errors.New("privileges must be non-empty")
	case len(cfg.Resources) == 0 && len(cfg.DynamicResources) == 0:
		return errors.New("resources or dynamic_resources must be non-empty")
	}
	return nil
}

// Validate validates the PrivilegeSetConfig. An alternative without
// privileges would be satisfied by any valid API Key.
func (cfg *PrivilegeSetConfig) Validate() error {
	if len(cfg.ApplicationPrivileges) == 0 {
		return errors.New("application_privileges must be non-empty")
	}
	return nil
}

// DynamicResource defines a resource that is extracted from client metadata
// at runtime, with optional formatting.
type DynamicResource struct {
	// Metadata holds the client metadata key to extract the resource value from.
	Metadata string `mapstructure:"metadata"`

	// Format holds an optional fmt.Sprintf-style format string for formatting
	// the metadata value. Must contain exactly one %s placeholder.
	// Defaults to "%s" if empty.
	Format string `mapstructure:"format"`
}

type CacheConfig struct {
	// KeyHeaders holds an optional set of headers to include in the
	// cache key, for partitioning the API Key space. If any headers
	// are missing from the request, an error will be returned.
	KeyHeaders []string `mapstructure:"key_headers,omitempty"`

	// KeyMetadata holds an optional set of client metadata keys to
	// include in the cache key, for partitioning the API Key space.
	// If any keys are missing from the client metadata, an error
	// will be returned, except for keys used only by any_of dynamic
	// resources: those are recorded as absent in the cache key.
	KeyMetadata []string `mapstructure:"key_metadata,omitempty"`

	// PBKDF2Iterations defines the iteration count for PBKDF2
	// for key derivation in cached API Keys.
	PBKDF2Iterations int `mapstructure:"pbkdf2_iterations,omitempty"`

	// Capacity defines the maximum number of API Key verification
	// results to cache. Once this is reached, the least recently
	// used entries will be evicted.
	Capacity uint32 `mapstructure:"capacity"`

	// TTL defines the duration before the cache key gets evicted
	TTL time.Duration `mapstructure:"ttl"`
}

func createDefaultConfig() component.Config {
	clientConfig := confighttp.NewDefaultClientConfig()
	clientConfig.Timeout = 10 * time.Second

	return &Config{
		ClientConfig: clientConfig,
		Header:       defaultHeader,
		Scheme:       defaultScheme,
		Cache: CacheConfig{
			Capacity:         1000,
			PBKDF2Iterations: 1000,
			TTL:              30 * time.Second,
		},
		Retry:              defaultElasticsearchRetryConfig,
		ElasticsearchRetry: defaultElasticsearchRetryConfig,
		ClientRetry: ClientRetryConfig{
			Enabled:    true,
			RetryDelay: time.Second,
		},
	}
}

func (cfg *CacheConfig) Validate() error {
	if cfg.Capacity <= 0 {
		return fmt.Errorf("invalid capacity: %d, must be greater than 0", cfg.Capacity)
	}
	if cfg.PBKDF2Iterations <= 0 {
		return fmt.Errorf("invalid pbkdf2_iterations: %d, must be greater than 0", cfg.PBKDF2Iterations)
	}
	if cfg.TTL <= 0 {
		return fmt.Errorf("invalid ttl: %s, must be greater than 0", cfg.TTL)
	}
	return nil
}

func (cfg *RetryConfig) Validate() error {
	if !cfg.Enabled {
		return nil
	}
	if cfg.MaxRetries < 0 {
		return fmt.Errorf("invalid max_retries: %d, must be non-negative", cfg.MaxRetries)
	}
	if cfg.InitialInterval <= 0 {
		return fmt.Errorf("invalid initial_interval: %s, must be greater than 0", cfg.InitialInterval)
	}
	if cfg.MaxInterval <= 0 {
		return fmt.Errorf("invalid max_interval: %s, must be greater than 0", cfg.MaxInterval)
	}
	if cfg.MaxInterval < cfg.InitialInterval {
		return fmt.Errorf("max_interval (%s) must be greater than or equal to initial_interval (%s)", cfg.MaxInterval, cfg.InitialInterval)
	}
	return nil
}

func (cfg *ClientRetryConfig) Validate() error {
	if !cfg.Enabled {
		return nil
	}
	if cfg.RetryDelay <= 0 {
		return fmt.Errorf("invalid retry_delay: %s, must be greater than 0", cfg.RetryDelay)
	}
	return nil
}

// Unmarshal unmarshals the DynamicResource configuration.
func (dr *DynamicResource) Unmarshal(conf *confmap.Conf) error {
	if err := conf.Unmarshal(dr); err != nil {
		return err
	}
	if dr.Format == "" {
		dr.Format = "%s"
	}
	return nil
}

// Validate validates the DynamicResource configuration.
func (dr *DynamicResource) Validate() error {
	if dr.Metadata == "" {
		return fmt.Errorf("metadata must be non-empty")
	}
	// Count occurrences of %s
	count := strings.Count(dr.Format, "%s")
	// Check for other format verbs (like %d, %v, etc.)
	// We'll do a simple check: count all % that aren't followed by s or %
	otherVerbs := 0
	for i := 0; i < len(dr.Format)-1; i++ {
		if dr.Format[i] == '%' {
			next := dr.Format[i+1]
			if next != 's' && next != '%' {
				otherVerbs++
			}
		}
	}
	if count != 1 {
		return fmt.Errorf("format must contain exactly one %%s placeholder, found %d", count)
	}
	if otherVerbs > 0 {
		return fmt.Errorf("format may only contain %%s placeholder and %%%% (literal percent), found other format verbs")
	}
	return nil
}

// Validate validates the Config.
func (cfg *Config) Validate() error {
	if cfg.Header == "" {
		return errors.New("header must be non-empty")
	}
	if h := cfg.Header; strings.TrimSpace(h) != h || strings.ContainsAny(h, " \t:") {
		return fmt.Errorf("header %q must be a valid HTTP header name without whitespace or colons", h)
	}
	if strings.ContainsAny(cfg.Scheme, " \t") {
		return fmt.Errorf("scheme %q must not contain whitespace", cfg.Scheme)
	}
	// Build a set of metadata keys in cache.key_metadata for quick lookup
	keyMetadataSet := make(map[string]bool)
	for _, key := range cfg.Cache.KeyMetadata {
		keyMetadataSet[key] = true
	}
	if err := validateDynamicResourceKeys("application_privileges", cfg.ApplicationPrivileges, keyMetadataSet); err != nil {
		return err
	}
	firstHasID := len(cfg.AnyOf) > 0 && cfg.AnyOf[0].ID != ""
	seenIDs := make(map[string]struct{}, len(cfg.AnyOf))
	for i, set := range cfg.AnyOf {
		hasID := set.ID != ""
		if hasID != firstHasID {
			missingIDIndex := i
			if hasID {
				missingIDIndex = 0
			}
			return fmt.Errorf("any_of::%d::id: IDs must be set on all alternatives or omitted from all", missingIDIndex)
		}
		if hasID {
			if !privilegeSetIDPattern.MatchString(set.ID) {
				return fmt.Errorf("any_of::%d::id: %q must match [a-z0-9_]+", i, set.ID)
			}
			if _, exists := seenIDs[set.ID]; exists {
				return fmt.Errorf("any_of::%d::id: duplicate id %q", i, set.ID)
			}
			seenIDs[set.ID] = struct{}{}
		}

		path := fmt.Sprintf("any_of::%d::application_privileges", i)
		if err := validateDynamicResourceKeys(path, set.ApplicationPrivileges, keyMetadataSet); err != nil {
			return err
		}
	}
	return nil
}

// validateDynamicResourceKeys checks that dynamic resource metadata keys are
// in cache.key_metadata, so cached decisions are scoped to the checked resources.
func validateDynamicResourceKeys(path string, apps []ApplicationPrivilegesConfig, keyMetadataSet map[string]bool) error {
	for i, app := range apps {
		for j, dr := range app.DynamicResources {
			if dr.Metadata != "" && !keyMetadataSet[dr.Metadata] {
				return fmt.Errorf(""+
					"%s::%d::dynamic_resources::%d: "+
					"dynamic resource metadata %q must be included in cache.key_metadata",
					path, i, j, dr.Metadata,
				)
			}
		}
	}
	return nil
}
