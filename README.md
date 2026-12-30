# GBL Cloud Alibaba

GBL adapters for service discovery, remote configuration, traffic control
and distributed transactions. Each adapter is a separate Go module.

Nacos, Sentinel and Seata use separate tags, such as `nacos/v0.2.0`.

## RocketMQ migration

New applications use [Contrib RocketMQ](https://github.com/gblgo/contrib/tree/main/mq/rocketmq) and `gbl.mq.rocketmq`. The [published Cloud Alibaba module](https://github.com/gblgo/cloud-alibaba/tree/rocketmq/v0.2.0/rocketmq) remains available as `github.com/gblgo/cloud-alibaba/rocketmq@v0.2.0` with `gbl.cloud.rocketmq`. Upgrade the CLI and migrate the import, YAML profiles and environment variables together. See the [migration steps](https://github.com/gblgo/contrib/tree/main/mq/rocketmq#migration-from-cloud-alibaba).

## Modules

| Guide | Features | Enable in `application.yaml` |
| --- | --- | --- |
| [Nacos Discovery](nacos/README.md) | Multi-server registration and discovery | `gbl.cloud.nacos.discovery.enabled` |
| [Nacos Config](nacos/README.md#remote-configuration) | Multi-server configuration and updates | `gbl.cloud.nacos.config.enabled` |
| [Sentinel](sentinel/README.md) | Route rate limits and client circuit breakers | `gbl.cloud.sentinel.enabled` |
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
- [Seata AT/XA, TCC reservations and Saga compensation](https://github.com/lutme/examples/tree/main/microservices/seata)
