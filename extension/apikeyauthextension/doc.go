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
// On successful authentication with any_of configured, the returned context's
// client.AuthData exposes the matched_privilege_set_indices attribute as a
// []int. It contains every matching entry's zero-based configuration index,
// ordered as configured. Entries skipped for missing dynamic metadata are
// omitted without changing the indices of other entries. The attribute and
// the existing api_key ID are available on cache hits as well as misses.
package apikeyauthextension // import "github.com/elastic/opentelemetry-collector-components/extension/apikeyauthextension"
