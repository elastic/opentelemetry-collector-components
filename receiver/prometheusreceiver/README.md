# Prometheus receiver (wrapper)

| Status    |                    |
| --------- | ------------------ |
| Stability | alpha: metrics     |

A receiver of type `prometheus` that wraps one of two implementations, selected with `passthrough`:

| `passthrough`     | Wrapped receiver                                                                                                              | Data schema                                                                                           |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `false` (default) | the upstream [`prometheus` receiver](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/receiver/prometheusreceiver) | OpenTelemetry: `job`/`instance` become resource attributes, classic histograms are assembled, ... |
| `true`            | the [`prometheusscrape` receiver](../prometheusscrapereceiver)                                                                | Prometheus: metric names and labels are kept as scraped                                               |

It exists because tools that integrate with the Prometheus receiver, like the OpenTelemetry operator and its
target allocator, only recognize the receiver under the `prometheus` key. With the default `passthrough: false`
the receiver behaves exactly like the upstream one, so it can replace it in a distribution without changing
existing configurations.

## Configuration

All the options of the wrapped receiver are set at the same level as `passthrough`. Both modes support `config`
(Prometheus scrape configuration) and `target_allocator`.

```yaml
receivers:
  prometheus:
    passthrough: true
    config:
      scrape_configs:
        - job_name: my-app
          static_configs:
            - targets: ["localhost:9090"]
    # Optional. The OpenTelemetry operator injects it when the target allocator is enabled.
    target_allocator:
      endpoint: http://my-collector-targetallocator:80
      interval: 30s
      collector_id: ${env:POD_NAME}
```

The options `trim_metric_suffixes`, `api_server`, `scrape_on_shutdown`, `initial_scrape_offset` and
`discovery_reload_on_startup` exist only in the upstream receiver and are rejected when `passthrough: true`.

## Tests

- `make test` runs unit tests and an in-process end-to-end test (`e2e_test.go`) of both modes, with static
  scrape jobs and with a fake target allocator configured as the operator renders it.
- `make -C kubestacktest kubestack-test` builds a collector with OCB, creates a kind cluster, installs the
  `opentelemetry-kube-stack` chart with the target allocator enabled, and checks both modes against the real
  operator-managed target allocator. It needs docker, kind, helm, kubectl and network access. Set
  `KEEP_CLUSTER=1` to keep the cluster, or `KIND_CLUSTER=<name>` to reuse one.
