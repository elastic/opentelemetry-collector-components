include ../../../Makefile.Common

# Runs the end-to-end test against a kind cluster with the opentelemetry-kube-stack chart and the target
# allocator. It needs docker, kind, helm and kubectl, and network access.
.PHONY: kubestack-test
kubestack-test:
	$(GOTEST) -tags kubestack -count=1 -timeout 30m -v ./...
