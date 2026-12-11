FROM alpine:3.21 AS certs
RUN apk --update add ca-certificates

FROM scratch
USER 10001
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --chmod=755 prometheus-wrapper-e2e /otelcol
ENTRYPOINT ["/otelcol"]
