# Sentinel for GBL

Import `_ "github.com/gblgo/cloud-alibaba/sentinel"` to register the adapter. The Sentinel Go SDK starts only when enabled. Rules apply per process.

```yaml
gbl:
  cloud:
    sentinel:
      enabled: true
      inbound:
        - {method: GET, route: "/orders/{id}", qps: 100}
      outbound:
        - {service: user-service, errors: 3, window: 10s, open: 5s}
```

An inbound rule matches the HTTP method and the registered route template exactly. All IDs share a single QPS limit. Excess requests return 429 before middleware and business handlers run.

An outbound rule counts failed logical calls to the named service within the window. Retries share one entry. Transport errors, timeouts and 5xx responses count. Caller cancellation, pre-send validation errors and 4xx responses do not trip the breaker. An open circuit skips the network. Handle `errors.Is(err, client.ErrCircuitOpen)` to choose a business fallback. After the cooldown, a successful probe restores traffic.

If a half-open probe is canceled or never sends a request, another caller can probe. GBL uses a dedicated outbound circuit breaker chain so abandoned probes do not count as successful downstream calls. Inbound requests still use the default Sentinel chain.

Use positive integer limits, unique keys and positive whole-millisecond durations. An enabled configuration source such as Nacos can replace the inbound and outbound lists at runtime. Invalid updates preserve the last valid rules. Empty lists remove rules. Component selection remains a startup setting.

The SDK uses process-wide rule managers. Reserve the resource names `METHOD /route` and `client:service` configured here for this adapter. Shutdown removes its own rules. The Go SDK sends its diagnostics to the GBL logger.
