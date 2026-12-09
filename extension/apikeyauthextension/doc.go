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

//go:generate mdatagen metadata.yaml

// Package apikeyauthextension authenticates API keys with Elasticsearch
// application privileges.
//
// Set an id on every any_of entry to expose the matched_privilege_set_ids
// attribute in the returned context's client.AuthData. On successful
// authentication, its []string value lists every matching ID in configuration
// order. Missing dynamic metadata may cause an alternative to be skipped.
// The attribute and the existing api_key ID are available on cache hits and
// misses. Configurations that omit every ID continue to authorize requests
// without exposing the attribute.
package apikeyauthextension // import "github.com/elastic/opentelemetry-collector-components/extension/apikeyauthextension"
