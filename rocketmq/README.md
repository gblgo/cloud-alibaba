# GBL RocketMQ

This optional module registers `cloud.rocketmq` with Boot. It uses the Apache RocketMQ 5 Go client and the Proxy gRPC endpoint. Use a matching GBL CLI and core checkout. The [two-service example](https://github.com/lutme/examples/tree/main/microservices/rocketmq) shows how to publish orders and consume them in the stock service.

## Publish and consume

Import `github.com/gblgo/cloud-alibaba/rocketmq`. The CLI generates typed subscriptions for ordinary package functions at build time.

```go
type Order struct {
    Id string `json:"id"`
}

func publish(order Order) error {
    return rocketmq.Send("Orders", order.Id, order)
}

// @Consumer("Orders")
func reserve(order Order) error {
    return reserveOnce(order.Id)
}
```

Send accepts a stable business key and a JSON-encodable payload. Use `SendContext(ctx, topic, key, value)` for an explicit deadline. Synchronous `Send` inherits the handler context. A timeout leaves the outcome uncertain. Retrying with the same business identifier requires consumer-side deduplication.

Use `func(ctx context.Context, order Order) error` when the handler needs the processing deadline or delivery metadata. `rocketmq.FromContext(ctx)` returns the message identifier, topic, keys and attempt number. A consumer-only app using a plain handler should keep a blank import of the adapter for `go mod tidy`. Register each topic once. For manual registration, call `Subscribe` or `SubscribeContext` during initialization and omit the annotation.

## Configuration

```yaml
gbl:
  cloud:
    rocketmq:
      enabled: true
      endpoint: 127.0.0.1:8081
      topics: [Orders]
      group: Stock
      workers: 2
      timeout: 5s
      handler-timeout: 15s
      invisible-duration: 30s
```

- Create the normal topic and the consumer group in a dedicated RocketMQ instance. The endpoint is a single Proxy host and port. Transport settings follow the SDK process environment. For a local plaintext proxy set the process variable `rocketmq.client.enableSsl=false` before starting the process.
- `topics` lists permitted outbound topics. Omit it for consumer-only services. Omit `group` for producer-only services. A process uses one consumer group for its annotated topics. Each worker receives one delivery at a time. The default is one worker.
- Optional settings include `namespace`, `access-key` and `secret-key`. Provide both credentials together via `GBL_CLOUD_ROCKETMQ_ACCESS_KEY` and `GBL_CLOUD_ROCKETMQ_SECRET_KEY`. Keep secrets out of YAML committed to version control.
- `timeout` bounds startup waiting, publishing and ACK calls. Use a handler deadline below the invisibility duration, leaving a full timeout for ACK. The adapter accepts invisibility durations from 10 seconds through 12 hours. The broker can impose further limits.
- Consumption starts in the Boot Ready phase. Stopping prevents new polls and drains active handlers within the remaining shutdown budget. Use a context-aware handler for cooperative cancellation. A handler that ignores cancellation can continue running after its deadline.

Only successfully decoded deliveries whose handler returns nil before its deadline are acknowledged. Errors, panics and timeouts leave a message unconfirmed. The broker controls redelivery and dead-letter handling. A lost ACK can also cause a duplicate. Record the business operation and its deduplication key in one local transaction. The adapter does not promise exactly-once delivery or atomicity between a producer database write and publication.
