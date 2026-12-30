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

- Create the normal topic and consumer group in a dedicated RocketMQ instance. Use `endpoint` for one Proxy or `endpoints` for a list. Transport settings follow the SDK process environment. For a local plaintext proxy set the process variable `rocketmq.client.enableSsl=false` before starting the process.
- `topics` lists permitted outbound topics. Omit it for consumer-only services. Omit `group` for producer-only services. A process uses one consumer group for its annotated topics. Each worker receives one delivery at a time. The default is one worker.
- Optional settings include `namespace`, `access-key` and `secret-key`. Provide both credentials together via `GBL_CLOUD_ROCKETMQ_ACCESS_KEY` and `GBL_CLOUD_ROCKETMQ_SECRET_KEY`. Keep secrets out of YAML committed to version control.
- `timeout` bounds startup waiting, publishing and ACK calls. Use a handler deadline below the invisibility duration, leaving a full timeout for ACK. The adapter accepts invisibility durations from 10 seconds through 12 hours. The broker can impose further limits.
- Consumption starts in the Boot Ready phase. Stopping prevents new polls and drains active handlers within the remaining shutdown budget. Use a context-aware handler for cooperative cancellation. A handler that ignores cancellation can continue running after its deadline.

Only successfully decoded deliveries whose handler returns nil before its deadline are acknowledged. Errors, panics and timeouts leave a message unconfirmed. The broker controls redelivery and dead-letter handling. A lost ACK can also cause a duplicate. Record the business operation and its deduplication key in one local transaction. The adapter does not promise exactly-once delivery or atomicity between a producer database write and publication.

## Multiple RocketMQ proxies · 多个 RocketMQ Proxy

Set `endpoints` to distinct Proxy gRPC addresses in one cluster. Use either the list or the existing `endpoint`. This producer and its consumers use the same address list. Keep the consumer group and `@Consumer` on the receiving side.

`endpoints` 填写同一集群中互不重复的 Proxy gRPC 地址。单入口仍可用 `endpoint`，两者互斥。下面是生产者配置，消费端使用同一组地址，保留消费组和 `@Consumer` 声明。

```yaml
gbl:
  cloud:
    rocketmq:
      enabled: true
      endpoints:
        - 127.0.0.1:8081
        - 127.0.0.1:8082
      topics: [GBL_Orders]
      timeout: 10s
```

The adapter gives one endpoint list to the SDK for each role. The SDK reconnects as needed. GBL submits each send once. Failover can delay delivery or cause transient errors. Check the outcome after a timeout, reuse the business key for any retry and deduplicate on consumption. GBL logs adapter startup and delivery warnings. The SDK retains its own internal logging.

适配器把列表交给一个 SDK 客户端处理每种角色的连接和重连。每条消息只提交一次，切换期间可能短暂报错或延迟投递。发送超时后先核对业务结果，重试要沿用业务键，消费端按业务键去重。GBL 记录适配器启动、接收和投递告警，SDK 内部日志保留原有行为。

Run `gbl run . --gbl.profiles.active=cluster` in both services of the [order and stock example](https://github.com/gblgo/examples/tree/main/microservices/rocketmq). Stop one proxy, submit a new order and verify that `/stock` eventually shows one deduction for it.

在[订单和库存示例](https://github.com/gblgo/examples/tree/main/microservices/rocketmq)两个目录分别执行 `gbl run . --gbl.profiles.active=cluster`。停掉一个 Proxy 后，发送另一个订单，确认 `/stock` 最终只扣减一次。

### Verify Broker failover

Use [RocketMQ Controller mode](https://rocketmq.apache.org/docs/deploymentOperations/03autofailover/) to manage the Broker role. GBL receives only Proxy addresses. In the [order and stock example](https://github.com/gblgo/examples/tree/main/microservices/rocketmq), RocketMQ 5.5.1 ran with two Proxies and three in-sync Brokers in one group. The NameServer hosted one Controller. It stayed online throughout.

With the consumer stopped, the producer received confirmation for order 88. After stopping the active Broker, `getSyncStateSet` showed a new master and a higher epoch. The restarted consumer processed 88 using the original ledger. Publishing 89 twice left three unique orders across four publications and stock at 997. Check `Stock event processed` for `applied=false` on a duplicate. The local ledger covers one consumer instance.

### 验证 Broker 切主

由 [RocketMQ Controller](https://rocketmq.apache.org/docs/deploymentOperations/03autofailover/) 管理 Broker 角色，GBL 只配置 Proxy 地址。[订单与库存示例](https://github.com/gblgo/examples/tree/main/microservices/rocketmq)实测使用 RocketMQ 5.5.1、两个 Proxy 和同组的三个同步 Broker。单个 Controller 与 NameServer 同进程，验收期间保持在线。

暂停消费者，确认订单 88 发布成功后停止主 Broker。用 `getSyncStateSet` 核对新主地址和递增的任期。消费者复用原库存文件启动后处理了 88。订单 89 再发布两次，最终共发布四次、三个唯一订单、库存 997。重复消息的 `Stock event processed` 日志显示 `applied=false`。本地账本只覆盖单实例消费者。
