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
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/elastic/opentelemetry-collector-components/extension/apikeyauthextension/internal/metadata"
)

func TestConfigValidatePrivilegeSetIDs(t *testing.T) {
	for _, tc := range []struct {
		name string
		ids  []string
		want string
	}{
		{name: "unique IDs", ids: []string{"apm", "legacy_source", "source_unrestricted2"}},
		{name: "all IDs omitted", ids: []string{"", ""}},
		{name: "duplicate ID", ids: []string{"apm", "legacy_source", "apm"}, want: `any_of::2::id: duplicate id "apm"`},
		{name: "first ID omitted", ids: []string{"", "apm"}, want: "any_of::0::id: IDs must be set on all alternatives or omitted from all"},
		{name: "last ID omitted", ids: []string{"apm", ""}, want: "any_of::1::id: IDs must be set on all alternatives or omitted from all"},
		{name: "uppercase ID", ids: []string{"APM"}, want: `any_of::0::id: "APM" must match [a-z0-9_]+`},
		{name: "ID with trailing whitespace", ids: []string{"apm "}, want: `any_of::0::id: "apm " must match [a-z0-9_]+`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			for _, id := range tc.ids {
				set := apmOrDefaultSource()[0]
				set.ID = id
				cfg.AnyOf = append(cfg.AnyOf, set)
			}
			err := confmap.Validate(cfg)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.want)
		})
	}
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		id                          component.ID
		expected                    *Config
		expectedUnmarshalErrMessage string
		expectedErrMessage          string
	}{
		{
			id:       component.NewID(metadata.Type),
			expected: createDefaultConfig().(*Config),
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom_header"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.Header = "X-Amz-Firehose-Access-Key"
				config.Scheme = ""
				return config
			}(),
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "empty_header"),
			expectedErrMessage: "header must be non-empty",
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "header_with_space"),
			expectedErrMessage: `header "Foo Bar" must be a valid HTTP header name without whitespace or colons`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "header_with_colon"),
			expectedErrMessage: `header "Authorization:" must be a valid HTTP header name without whitespace or colons`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "scheme_with_space"),
			expectedErrMessage: `scheme "Api Key" must not contain whitespace`,
		},
		{
			id: component.NewIDWithName(metadata.Type, "application_privileges"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
					Application: "my_app",
					Privileges:  []string{"read", "write"},
					Resources:   []string{"*"},
				}}
				return config
			}(),
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_cache_capacity"),
			expectedErrMessage: "cache: invalid capacity: 0, must be greater than 0",
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_cache_ttl"),
			expectedErrMessage: "cache: invalid ttl: 0s, must be greater than 0",
		},
		{
			id: component.NewIDWithName(metadata.Type, "dynamic_resources"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ApplicationPrivileges = []ApplicationPrivilegesConfig{{
					Application: "my_app",
					Privileges:  []string{"write"},
					Resources:   []string{"static-resource"},
					DynamicResources: []DynamicResource{{
						Metadata: "X-Resource-Name",
						Format:   "resource:%s",
					}, {
						Metadata: "X-Resource-Name-Default-Format",
						Format:   "%s",
					}},
				}}
				config.Cache.KeyMetadata = []string{
					"X-Resource-Name",
					"X-Resource-Name-Default-Format",
				}
				return config
			}(),
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "dynamic_resources_missing_metadata"),
			expectedErrMessage: `application_privileges::0::dynamic_resources::0: metadata must be non-empty`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "dynamic_resources_missing_cache_key_metadata"),
			expectedErrMessage: `application_privileges::0::dynamic_resources::0: dynamic resource metadata "X-Resource-Name" must be included in cache.key_metadata`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "dynamic_resources_invalid_format"),
			expectedErrMessage: `application_privileges::0::dynamic_resources::0: format must contain exactly one %s placeholder, found 0`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "dynamic_resources_multiple_format"),
			expectedErrMessage: `application_privileges::0::dynamic_resources::0: format must contain exactly one %s placeholder, found 2`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "dynamic_resources_empty_metadata"),
			expectedErrMessage: `application_privileges::0::dynamic_resources::0: metadata must be non-empty`,
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom_retry"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ElasticsearchRetry = RetryConfig{
					Enabled:         true,
					MaxRetries:      5,
					InitialInterval: 200 * time.Millisecond,
					MaxInterval:     10 * time.Second,
				}
				return config
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom_retry_legacy"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.Retry = RetryConfig{
					Enabled:         true,
					MaxRetries:      7,
					InitialInterval: 150 * time.Millisecond,
					MaxInterval:     9 * time.Second,
				}
				return config
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom_retry_both_keys_prefer_new"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.Retry = RetryConfig{
					Enabled:         true,
					MaxRetries:      7,
					InitialInterval: 150 * time.Millisecond,
					MaxInterval:     9 * time.Second,
				}
				config.ElasticsearchRetry = RetryConfig{
					Enabled:         true,
					MaxRetries:      5,
					InitialInterval: 200 * time.Millisecond,
					MaxInterval:     10 * time.Second,
				}
				return config
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "retry_disabled"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ElasticsearchRetry.Enabled = false
				return config
			}(),
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_retry_max_retries"),
			expectedErrMessage: `elasticsearch_retry: invalid max_retries: -1, must be non-negative`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_retry_initial_interval"),
			expectedErrMessage: `elasticsearch_retry: invalid initial_interval: 0s, must be greater than 0`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_retry_max_interval"),
			expectedErrMessage: `elasticsearch_retry: invalid max_interval: 0s, must be greater than 0`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_retry_interval_order"),
			expectedErrMessage: `elasticsearch_retry: max_interval (1s) must be greater than or equal to initial_interval (10s)`,
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom_client_retry"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ClientRetry = ClientRetryConfig{
					Enabled:    true,
					RetryDelay: 3 * time.Second,
				}
				return config
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "client_retry_disabled"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ClientRetry = ClientRetryConfig{
					Enabled:    false,
					RetryDelay: 3 * time.Second,
				}
				return config
			}(),
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom_timeout"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.ClientConfig.Timeout = 7 * time.Second
				return config
			}(),
		},
		{
			id:                          component.NewIDWithName(metadata.Type, "deprecated_has_privileges_timeout"),
			expectedUnmarshalErrMessage: "decoding failed due to the following error(s):\n\n'apikeyauthextension.Config' has invalid keys: has_privileges_timeout",
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "invalid_client_retry_delay"),
			expectedErrMessage: `client_retry: invalid retry_delay: 0s, must be greater than 0`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "application_privileges_missing_resources"),
			expectedErrMessage: `application_privileges::0: resources or dynamic_resources must be non-empty`,
		},
		{
			id: component.NewIDWithName(metadata.Type, "any_of"),
			expected: func() *Config {
				config := createDefaultConfig().(*Config)
				config.AnyOf = apmOrDynamicSource()
				config.AnyOf[0].ID = "apm"
				config.AnyOf[1].ID = "named_source"
				config.Cache.KeyMetadata = []string{"X-Source-Id"}
				return config
			}(),
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "any_of_empty_set"),
			expectedErrMessage: `any_of::0: application_privileges must be non-empty`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "any_of_missing_resources"),
			expectedErrMessage: `any_of::0::application_privileges::0: resources or dynamic_resources must be non-empty`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "any_of_missing_privileges"),
			expectedErrMessage: `any_of::0::application_privileges::0: privileges must be non-empty`,
		},
		{
			id:                 component.NewIDWithName(metadata.Type, "any_of_missing_cache_key_metadata"),
			expectedErrMessage: `any_of::0::application_privileges::0::dynamic_resources::0: dynamic resource metadata "X-Source-Id" must be included in cache.key_metadata`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
			assert.NoError(t, err)

			factory := NewFactory()
			cfg := factory.CreateDefaultConfig()
			sub, err := cm.Sub(tt.id.String())
			assert.NoError(t, err)
			err = sub.Unmarshal(cfg)
			if tt.expectedUnmarshalErrMessage != "" {
				require.Error(t, err)
				assert.EqualError(t, err, tt.expectedUnmarshalErrMessage)
				return
			}
			assert.NoError(t, err)

			err = confmap.Validate(cfg)
			if tt.expectedErrMessage != "" {
				require.Error(t, err)
				assert.EqualError(t, err, tt.expectedErrMessage)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, tt.expected, cfg)
		})
	}

}
