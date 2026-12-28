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

## Options

Use one server address in `host:port` form. The SDK also connects to the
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

Run `go test -race ./...` inside this module. The tests use fake SDK clients.
The [multi-service example](https://github.com/gblgo/examples/tree/main/microservices/alibaba)
includes real Nacos configuration tests and Spring Cloud Alibaba HTTP calls.
