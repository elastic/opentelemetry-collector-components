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

//go:build kubestack

package kubestacktest

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	image       = "prometheus-wrapper-e2e:test"
	chartRepo   = "https://open-telemetry.github.io/opentelemetry-helm-charts"
	chartName   = "opentelemetry-kube-stack"
	chartVer    = "0.29.1" // the pinned chart version; the scheduled CI run overrides it with the latest one
	releaseName = "ks"
)

// leOne matches the bucket boundary of 1 as the endpoint receives it, which the target may expose as 1 or 1.0.
var leOne = regexp.MustCompile(`-> le: Str\(1(\.0)?\)`)

// chartVersion is the kube-stack chart version to install: KUBESTACK_CHART_VERSION if set, otherwise the pinned one.
func chartVersion() string {
	if v := os.Getenv("KUBESTACK_CHART_VERSION"); v != "" {
		return v
	}
	return chartVer
}

type env struct {
	kubeconfig string
}

// run executes a command and fails the test with its output if it fails. The commands only see the
// kubeconfig of the test cluster, never the one of the user.
func (e *env) run(t *testing.T, timeout time.Duration, name string, args ...string) string {
	t.Helper()
	out, err := e.exec(timeout, nil, name, args...)
	require.NoErrorf(t, err, "%s %s\n%s", name, strings.Join(args, " "), out)
	return out
}

func (e *env) exec(timeout time.Duration, extra []string, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = append(os.Environ(), extra...)
	if e.kubeconfig != "" {
		cmd.Env = append(cmd.Env, "KUBECONFIG="+e.kubeconfig)
	}
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err := cmd.Run()
	return buf.String(), err
}

func (e *env) kubectl(t *testing.T, args ...string) string {
	t.Helper()
	return e.run(t, 5*time.Minute, "kubectl", args...)
}

func (e *env) tryKubectl(args ...string) (string, error) {
	return e.exec(time.Minute, nil, "kubectl", args...)
}

func requireTools(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"docker", "kind", "helm", "kubectl", "go"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is required: %v", tool, err)
		}
	}
}

// buildImage builds a collector with the wrapper receiver and the debug exporter with OCB, for linux.
func buildImage(t *testing.T, e *env) {
	t.Helper()
	build := []string{"GOOS=linux", "GOARCH=" + runtime.GOARCH, "CGO_ENABLED=0"}
	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	// Resolve the builder for the host first, as only the collector it generates is built for linux.
	// The output also has the downloads of a cold module cache, the path of the builder is the last line.
	resolved := strings.Split(strings.TrimSpace(e.run(t, 10*time.Minute, "go", "tool", "-C", filepath.Join(root, "internal", "tools"),
		"-n", "go.opentelemetry.io/collector/cmd/builder")), "\n")
	builder := strings.TrimSpace(resolved[len(resolved)-1])
	out, err := e.exec(20*time.Minute, build, builder, "--config", mustAbs(t, "testdata/manifest.yaml"),
		"--output-path", mustAbs(t, "_build"))
	require.NoErrorf(t, err, "building the collector:\n%s", out)
	e.run(t, 10*time.Minute, "docker", "build", "-t", image, "-f", "testdata/Dockerfile", "_build")
}

func mustAbs(t *testing.T, p string) string {
	t.Helper()
	abs, err := filepath.Abs(p)
	require.NoError(t, err)
	return abs
}

// cluster creates a dedicated kind cluster (or reuses KIND_CLUSTER if it exists) with its own kubeconfig.
func cluster(t *testing.T, e *env) {
	t.Helper()
	name := os.Getenv("KIND_CLUSTER")
	if name == "" {
		name = "prom-wrapper-e2e"
	}
	e.kubeconfig = filepath.Join(t.TempDir(), "kubeconfig")

	existing := e.run(t, time.Minute, "kind", "get", "clusters")
	if !strings.Contains("\n"+existing, "\n"+name+"\n") {
		e.run(t, 10*time.Minute, "kind", "create", "cluster", "--name", name, "--kubeconfig", e.kubeconfig, "--wait", "3m")
		if os.Getenv("KEEP_CLUSTER") == "" {
			// Only the cluster created here is ever deleted.
			t.Cleanup(func() { _, _ = e.exec(5*time.Minute, nil, "kind", "delete", "cluster", "--name", name) })
		}
	} else {
		kc := e.run(t, time.Minute, "kind", "get", "kubeconfig", "--name", name)
		require.NoError(t, os.WriteFile(e.kubeconfig, []byte(kc), 0o600))
	}
	e.run(t, 10*time.Minute, "kind", "load", "docker-image", image, "--name", name)
}

func installKubeStack(t *testing.T, e *env) {
	t.Helper()
	args := []string{
		"upgrade", "--install", releaseName, chartName, "--repo", chartRepo, "--version", chartVersion(),
		"-f", "testdata/values.yaml", "--wait", "--timeout", "10m",
	}
	// The operator webhook may not be ready when the collectors are created on a fresh install.
	var out string
	var err error
	for range 4 {
		if out, err = e.exec(15*time.Minute, nil, "helm", args...); err == nil {
			return
		}
		t.Logf("helm install failed, retrying:\n%s", out)
		time.Sleep(15 * time.Second)
	}
	require.NoErrorf(t, err, "helm install:\n%s", out)
}

func (e *env) waitFor(t *testing.T, what string, timeout time.Duration, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	last := ""
	for time.Now().Before(deadline) {
		ok, detail := cond()
		if ok {
			return
		}
		last = detail
		time.Sleep(3 * time.Second)
	}
	require.FailNowf(t, "timeout", "waiting for %s; last state:\n%s", what, last)
}

// generateTraffic requests the example app through the API server proxy so that its counters and histograms
// have series.
func (e *env) generateTraffic(t *testing.T) {
	t.Helper()
	pod := strings.TrimSpace(e.kubectl(t, "get", "pod", "-l", "app=prom-example", "-o", "jsonpath={.items[0].metadata.name}"))
	for range 5 {
		_, _ = e.tryKubectl("get", "--raw", fmt.Sprintf("/api/v1/namespaces/default/pods/%s:8080/proxy/", pod))
	}
}

func TestKubeStackTargetAllocator(t *testing.T) {
	requireTools(t)
	e := &env{}

	buildImage(t, e)
	cluster(t, e)
	installKubeStack(t, e)

	e.kubectl(t, "apply", "-f", "testdata/app.yaml")
	e.kubectl(t, "rollout", "status", "deployment/prom-example", "--timeout=5m")

	for _, tc := range []struct {
		name        string
		passthrough bool
	}{
		{"upstream", false},
		{"passthrough", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cr := releaseName + "-" + tc.name
			pod := cr + "-collector-0"

			e.waitFor(t, pod+" to be ready", 5*time.Minute, func() (bool, string) {
				out, err := e.tryKubectl("get", "pod", pod, "-o", "jsonpath={.status.containerStatuses[0].ready}")
				return err == nil && out == "true", out
			})

			// The operator moved the scrape configs to the target allocator and injected target_allocator,
			// while the passthrough option of the wrapper has been left as configured.
			// The name of its ConfigMap has a hash of the content as suffix.
			var cmName string
			for _, n := range strings.Fields(e.kubectl(t, "get", "configmap", "-o", "name")) {
				if strings.HasPrefix(n, "configmap/"+cr+"-collector-") {
					cmName = n
				}
			}
			require.NotEmpty(t, cmName, "ConfigMap of %s not found", cr)
			cm := e.kubectl(t, "get", cmName, "-o", "jsonpath={.data.collector\\.yaml}")
			assert.Contains(t, cm, "target_allocator")
			assert.Contains(t, cm, "collector_id")
			assert.Equal(t, tc.passthrough, strings.Contains(cm, "passthrough: true"), "collector config:\n%s", cm)

			// The target allocator discovers the PodMonitor of the example app.
			e.waitFor(t, "the target allocator to know the example app job", 3*time.Minute, func() (bool, string) {
				out, err := e.tryKubectl("get", "--raw", "/api/v1/namespaces/default/services/"+cr+"-targetallocator:80/proxy/jobs")
				return err == nil && strings.Contains(out, "prom-example"), out
			})

			var logs string
			e.waitFor(t, "metrics of the example app in the collector output", 5*time.Minute, func() (bool, string) {
				e.generateTraffic(t)
				out, err := e.tryKubectl("logs", pod)
				logs = out
				return err == nil && strings.Contains(out, "Name: http_requests_total") && strings.Contains(out, "Name: up"), out
			})
			// The target allocator may not be up yet when the collector starts, so errors to reach it are expected
			// at first. A configuration problem would instead stop the collector from producing any data.
			assert.NotContains(t, logs, "invalid keys")

			if tc.passthrough {
				// Prometheus schema: job and instance are labels of the series, nothing on the resource.
				assert.Contains(t, logs, "-> job: Str(default/prom-example")
				assert.Contains(t, logs, "-> instance: Str(")
				assert.Contains(t, logs, "Name: http_request_duration_seconds_bucket")
				assert.NotContains(t, logs, "-> service.instance.id:")

				// The recommended remote write exporter configuration sends the bucket series with the
				// `le` label as scraped, without reformatting such as the unit suffix or a translated name.
				capturePod := releaseName + "-capture-collector-0"
				e.waitFor(t, "the histogram in the remote write endpoint", 3*time.Minute, func() (bool, string) {
					e.generateTraffic(t)
					out, err := e.tryKubectl("logs", capturePod)
					return err == nil && strings.Contains(out, "http_request_duration_seconds_bucket") &&
						leOne.MatchString(out), out
				})
				return
			}
			// OpenTelemetry schema: job and instance move to the resource and histograms are assembled.
			assert.Contains(t, logs, "service.name: Str(default/prom-example")
			assert.Contains(t, logs, "service.instance.id: Str(")
			assert.Contains(t, logs, "Name: http_request_duration_seconds\n")
			assert.NotContains(t, logs, "-> job: Str(")
			assert.NotContains(t, logs, "http_request_duration_seconds_bucket")
		})
	}
}
