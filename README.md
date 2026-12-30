# GBL Cloud Alibaba

GBL adapters for service discovery, remote configuration, traffic control,
messaging and distributed transactions. Each adapter is a separate Go module.

All four adapters target `v0.2.0`. Each tag starts with the adapter directory, such as `nacos/v0.2.0`. Until the [module tags](https://github.com/gblgo/examples/tree/main/microservices#planned-module-tags) are published, use the [shared workspace](https://github.com/gblgo/examples/tree/main/microservices#run-from-sibling-checkouts).

## Modules

| Guide | Features | Enable in `application.yaml` |
| --- | --- | --- |
| [Nacos Discovery](nacos/README.md) | Multi-server registration and discovery | `gbl.cloud.nacos.discovery.enabled` |
| [Nacos Config](nacos/README.md#remote-configuration) | Multi-server configuration and updates | `gbl.cloud.nacos.config.enabled` |
| [Sentinel](sentinel/README.md) | Route rate limits and client circuit breakers | `gbl.cloud.sentinel.enabled` |
| [RocketMQ](rocketmq/README.md) | Multi-proxy publishing and consumption | `gbl.cloud.rocketmq.enabled` |
| [Seata](seata/README.md) | MySQL and PostgreSQL AT/XA, TCC, Saga, Raft | `gbl.cloud.seata.enabled` |

Nacos discovery and configuration share one import and can be enabled independently.

## Quick start

This example limits `GET /ping` to 10 requests per second per process.
It uses the Sentinel Go SDK with local rules and needs no external server.

```go
package main

import (
    _ "github.com/gblgo/cloud-alibaba/sentinel"
    "github.com/gblgo/gbl"
)

// @Get("/ping")
func ping() string { return "pong" }

func main() { gbl.Run() }
```

Save the following `application.yaml` next to `main.go` and start the application with `gbl run .`.
Requests over the limit receive HTTP 429.

```yaml
gbl:
  cloud:
    sentinel:
      enabled: true
      inbound:
        - {method: GET, route: "/ping", qps: 10}
```

## Examples

- [Nacos discovery and calls between Go and Spring Cloud Alibaba](https://github.com/lutme/examples/tree/main/microservices/alibaba)
- [Sentinel rate limiting and circuit breaking](https://github.com/lutme/examples/tree/main/microservices/governance)
- [RocketMQ order events and stock updates](https://github.com/lutme/examples/tree/main/microservices/rocketmq)
- [Seata AT/XA, TCC reservations and Saga compensation](https://github.com/lutme/examples/tree/main/microservices/seata)
