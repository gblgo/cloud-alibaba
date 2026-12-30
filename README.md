# GBL Cloud Alibaba

GBL adapters for service discovery, remote configuration, traffic control,
messaging and distributed transactions. Each adapter is a separate Go module.

GBL 的阿里微服务组件，提供服务发现、配置管理、流量控制、消息收发和分布式事务。每个适配器都是独立的 Go 模块，可按需引入。

All four adapters target `v0.2.0`. Until the [module tags](https://github.com/gblgo/examples/tree/main/microservices#planned-module-tags) are published, use the [shared workspace](https://github.com/gblgo/examples/tree/main/microservices#run-from-sibling-checkouts).

四个适配器计划发布 `v0.2.0`，分别使用 `nacos/`、`rocketmq/`、`seata/` 和 `sentinel/` 作为标签前缀。发布前请使用[本地工作区](https://github.com/gblgo/examples/tree/main/microservices#run-from-sibling-checkouts)。

## Modules · 组件

| Guide · 使用指南 | Features · 功能 | Enable in `application.yaml` · 启用开关 |
| --- | --- | --- |
| [Nacos Discovery](nacos/README.md) | Multi-server registration and discovery · 多节点注册与发现 | `gbl.cloud.nacos.discovery.enabled` |
| [Nacos Config](nacos/README.md#remote-configuration) | Multi-server configuration and updates · 多节点配置与动态更新 | `gbl.cloud.nacos.config.enabled` |
| [Sentinel](sentinel/README.md) | Route rate limits and client circuit breakers · 路由限流与调用熔断 | `gbl.cloud.sentinel.enabled` |
| [RocketMQ](rocketmq/README.md) | Multi-proxy publishing and consumption · 多 Proxy 发布与消费 | `gbl.cloud.rocketmq.enabled` |
| [Seata](seata/README.md) | MySQL and PostgreSQL AT/XA, TCC, Saga, Raft · 双库事务、业务预留与状态机补偿 | `gbl.cloud.seata.enabled` |

Nacos discovery and configuration share one import and can be enabled independently.

Nacos 的注册发现与配置管理共用一个模块，两个开关可独立设置。

## Quick start · 快速开始

This example limits `GET /ping` to 10 requests per second per process.
It uses the Sentinel Go SDK with local rules and needs no external server.

下面的示例使用 Sentinel Go SDK 和本地规则，将每个服务进程的 `GET /ping` 限制为每秒 10 次请求，无需部署外部服务。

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

在 `main.go` 同级目录创建以下 `application.yaml`，执行 `gbl run .` 启动应用。超出限额的请求返回 HTTP 429。

```yaml
gbl:
  cloud:
    sentinel:
      enabled: true
      inbound:
        - {method: GET, route: "/ping", qps: 10}
```

## Examples · 官方示例

- [Nacos and Spring Cloud Alibaba · 服务发现与跨语言调用](https://github.com/lutme/examples/tree/main/microservices/alibaba)
- [Sentinel · 限流与熔断](https://github.com/lutme/examples/tree/main/microservices/governance)
- [RocketMQ · 订单消息与库存消费](https://github.com/lutme/examples/tree/main/microservices/rocketmq)
- [Seata · AT/XA、TCC 预留与 Saga 补偿](https://github.com/lutme/examples/tree/main/microservices/seata)
