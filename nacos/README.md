# GBL Nacos Discovery

The optional naming adapter registers with Boot on import. It uses the
[official Go SDK](https://github.com/nacos-group/nacos-sdk-go) and works
with the standard GBL entry point.

```go
package main

import (
    _ "github.com/gblgo/cloud-alibaba/nacos"
    "github.com/gblgo/gbl"
)

func main() { gbl.Run() }
```

Save `application.yaml` next to the main package and run `gbl run .`.

```yaml
gbl:
  application:
    name: user-service
  server:
    port: 9802
  cloud:
    nacos:
      server-addr: 127.0.0.1:8848
      discovery:
        enabled: true
        group: DEFAULT_GROUP
```

Only enabled discovery creates a naming client. Registration uses the bound
HTTP port, including an OS-assigned port. Boot publishes the instance at
Ready and deregisters it before draining requests. The adapter uses ephemeral
instances. With a wildcard listener it chooses the local IP that routes to
the Nacos server. Set `discovery.ip` explicitly for multi-interface hosts,
containers, or a local registry shared by remote callers.

## Nacos server lists · Nacos 集群入口

Both configuration and naming read `gbl.cloud.nacos.server-addrs`. Use either this nonempty list of distinct endpoints or the original `server-addr`. Supply bootstrap addresses and credentials locally when using remote configuration.

配置中心和注册发现都读取 `gbl.cloud.nacos.server-addrs`。单地址仍可用 `server-addr`。两种配置只能选一种，列表不可为空或包含重复项。使用配置中心时，启动地址和凭据必须在本地提供。

```yaml
gbl:
  cloud:
    nacos:
      server-addrs:
        - 127.0.0.1:8848
        - 127.0.0.1:8858
        - 127.0.0.1:8868
      discovery:
        enabled: true
        register: false
      config:
        enabled: true
        group: GBL_DEMO
        data-id: inventory-service.yaml
```

Supply HTTP addresses from one cluster. Allow the gRPC port of each server, e.g. 9858 for 8858. The Nacos SDK handles selection and reconnection. `discovery.cluster` names the application instance group. This example discovers services only. To advertise an instance, set `gbl.application.name` and enable `discovery.register`.

填写同一集群的 HTTP 地址。每个节点的 gRPC 端口为 HTTP 端口加 1000，例如 8858 对应 9858。节点选择和重连由 Nacos SDK 管理。`discovery.cluster` 表示业务实例所属集群。上例只发现服务，发布实例时还要配置 `gbl.application.name` 并启用 `discovery.register`。

In each of the three Go services in the [official example](https://github.com/gblgo/examples/tree/main/microservices/alibaba), run `gbl run . --gbl.profiles.active=cluster`. Publish `remote.yaml` as `inventory-service.yaml` in `GBL_DEMO` before starting inventory. With one endpoint offline, verify the order-to-user call and publish a new stock value. Check `/stock` for the update.

在[官方示例](https://github.com/gblgo/examples/tree/main/microservices/alibaba)的三个 Go 服务目录分别运行 `gbl run . --gbl.profiles.active=cluster`。先将 `remote.yaml` 发布到 `GBL_DEMO` 下的 `inventory-service.yaml`。停掉一个入口后，检查订单服务仍能调用用户服务，并再次发布库存配置，确认 `/stock` 出现新值。

### Verify a Nacos leader change

Reserve distinct ports on each host. Nacos 3.2.4 uses HTTP, client gRPC (HTTP + 1000), peer gRPC (HTTP + 1001) and JRaft (HTTP − 1000). For example, adjacent HTTP ports 8848 and 8849 would both require 9849. The [three-service example](https://github.com/gblgo/examples/tree/main/microservices/alibaba) uses 8848, 8858 and 8868. See the [Nacos deployment guide](https://nacos.io/en/docs/latest/manual/admin/deployment/deployment-cluster/).

In a local three-process cluster, stopping the `nacos_config` leader moved the group from term 1 to term 2. The stock service applied 42 → 73 during the outage and 88 after the node rejoined. The order service discovered a new user-service address on port 9803 without a restart.

### 验证 Nacos 选主

同机多节点要错开 HTTP、客户端 gRPC（HTTP + 1000）、节点间 gRPC（HTTP + 1001）和 JRaft（HTTP − 1000）端口。连续的 8848 和 8849 会同时占用 9849。[三服务示例](https://github.com/gblgo/examples/tree/main/microservices/alibaba)改用 8848、8858、8868。参见 [Nacos 部署最佳实践](https://nacos.io/docs/v3.2/manual/admin/deployment/deployment-best-practices/)。

本机三个 Nacos 3.2.4 进程实测，停掉 `nacos_config` 组主节点后，任期从 1 变为 2。库存配置从 42 刷新至 73，节点重新加入后再刷新至 88。用户服务换到 9803 端口，订单服务无需重启就发现了新地址。

## Options

Use `host:port` for every server address. The SDK also connects to the
[gRPC port](https://www.nacos.io/en/docs/v3.2/manual/admin/system-configurations/)
at port + 1000. The default ports are 8848 and 9848. Provide the namespace
ID in `gbl.cloud.nacos.namespace` when using a private namespace. Configure
credentials through `GBL_CLOUD_NACOS_USERNAME` and `GBL_CLOUD_NACOS_PASSWORD`
when required. The Go SDK sends logs to GBL. Cache files use the OS user
cache under `gbl/nacos`. A new process starts without loading persisted instances.

| Key under `gbl.cloud.nacos.discovery` | Default | Effect |
| --- | --- | --- |
| `enabled` | false | Start Nacos naming |
| `register` | true | Publish `gbl.application.name` using the actual listener port |
| `group` | DEFAULT_GROUP | Scope both registration and subscriptions |
| `cluster` | DEFAULT | Cluster advertised by this instance |
| `ip` | automatic | Advertised IP address |
| `scheme` | http or https | HTTP protocol advertised in metadata, inferred from the Boot certificate file |
| `weight` | 1 | Use positive integer weights for SDK selection |
| `metadata` | empty | Custom string labels |

## Consumers

Enable `gbl.cloud.client.enabled` and use `@Client("user-service")`.
Keep a normal Cloud Client import for the generated proxy. Set
`discovery.register: false` for a consumer that only looks up other services.
Static addresses take precedence for explicitly configured service names.
Each remaining service shares one SDK subscription, opened on first use.
Nacos owns the instance cache and handles resubscription. Each HTTP attempt,
including a retry, calls `SelectOneHealthyInstance` with the service and
group. The same endpoint can be selected twice. The Go SDK v2.3.6 uses
weighted random selection and truncates weights to integers. If all eligible
weights are below 1, selection fails with `loadbalance.ErrNoInstances`.

The SDK updates its cache even on an empty list. GBL checks the naming
connection every two seconds, once per SDK client. After a detected outage,
`gbl.cloud.client.max-stale` limits how long calls may still use the SDK
cache (zero by default). Connection detection can take additional time.
The shared subscription can finish even if its first caller times out.

## Remote configuration

Use the same import as for discovery. Configure a separate group and data ID.
Publish the document before startup. A config-only application can omit the
discovery section and application name.

```yaml
gbl:
  cloud:
    nacos:
      server-addr: 127.0.0.1:8848
      config:
        enabled: true
        group: GBL_DEMO
        data-id: inventory-service.yaml
```

The config group defaults to `DEFAULT_GROUP`. Both clients use the same
local address, namespace and credentials. Missing, empty or invalid initial
documents fail startup. Remote YAML may supply business values and startup
settings. Keep `gbl.cloud.nacos`, `gbl.profiles` and `gbl.application.name`
local. Environment variables and command-line flags take priority.

Register typed readers with `github.com/gblgo/gbl/boot/config`. The adapter
listens before the first read. On change it fetches the latest document,
coalescing notifications. Boot keeps the previous values on invalid updates
and retries failed reads with backoff. A later valid change takes effect
without restarting. Listener cancellation precedes SDK cleanup.

The [multi-service example](https://github.com/gblgo/examples/tree/main/microservices/alibaba)
includes real Nacos configuration tests and Spring Cloud Alibaba HTTP calls.
