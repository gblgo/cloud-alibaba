# GBL Cloud Alibaba Seata

The `github.com/gblgo/cloud-alibaba/seata` module uses the [Apache Seata Go SDK](https://github.com/apache/incubator-seata-go/tree/v2.2.0) v2.2.0. Seata Server coordinates global transactions. The SDK manages MySQL and PostgreSQL AT/XA resources, TCC actions and Saga state machines, registers branches and handles the second phase. GBL loads the configuration at startup and propagates the transaction identifier (XID) through the request context and declarative HTTP clients.

## Setup

Import the module in your Go application and keep `gbl.Run()` as the entry point. Boot initializes Seata when `gbl.cloud.seata.enabled` is true. The following `application.yaml` fragment configures the service that starts the transaction.

```yaml
gbl:
  cloud:
    seata:
      enabled: true
      config: seata.yaml
      timeout: 15s
      mysql-dsn: ""
      participants: [stock-service]
```

* `config` points to the SDK configuration file. Relative paths resolve from the working directory. The [order service](https://github.com/lutme/examples/blob/main/microservices/seata/order-service/seata.yaml) uses `registry.type: file` to connect directly to the transaction coordinator (TC).
* `timeout` sets the global transaction timeout and defaults to 30 seconds. The initiating request's deadline and cancellation also apply to the business logic. The SDK completes the transaction using its own RPC timeouts and retry settings.
* Create an [undo_log table for MySQL](https://github.com/lutme/examples/blob/main/microservices/seata/undo_log.sql) in each database that participates in AT mode. For a shared data source, set `GBL_DATASOURCE_DSN` and remove `mysql-dsn` from the example. Without a shared data source, the legacy `GBL_CLOUD_SEATA_MYSQL_DSN` setting can supply a dedicated pool for `seata.Branch`. A service that only starts transactions can omit the data source.
* `participants` lists the downstream services that receive the SDK's `TX_XID` header automatically. Enable `accept-xid: true` only on trusted internal services. Public entry points ignore incoming XIDs by default. Participants must authenticate the caller before writing to the database. An XID alone does not prove the caller's identity.

## Choose a transaction mode

Set `gbl.cloud.seata.mode` before startup. Keep `enabled: true` and `config: seata.yaml`. The default is `at`. Restart the service after a change.

| Mode | Use case | Integration |
| --- | --- | --- |
| `at` | Short transactions with reversible SQL writes | Use `mysql` or `pgx` and install `undo_log` in each participating database |
| `xa` | Databases with prepared transactions that can hold locks through phase two | Use `mysql` or `pgx`. No undo table is needed |
| `tcc` | Business-defined reservation, confirmation and release | Declare an action with `@TCC` and call `seata.Try` in a global transaction |
| `saga` | Long workflows with independently committed steps | Configure forward and compensating tasks in the SDK's JSON state machine |

### PostgreSQL AT and XA

```yaml
gbl:
  datasource:
    enabled: true
    driver: pgx
    dsn: ""
  cloud:
    seata:
      enabled: true
      config: seata.yaml
      mode: at
```

Supply `GBL_DATASOURCE_DSN`. For GORM, import `_ "github.com/gblgo/contrib/orm/gorm/postgres"`. Only the default primary uses the SDK's AT or XA driver. For a standalone `seata.Branch` pool, disable the shared datasource and set exactly one of `cloud.seata.postgres-dsn` and `cloud.seata.mysql-dsn`.

- PostgreSQL AT uses [undo_log-postgres.sql](https://github.com/gblgo/examples/blob/main/microservices/seata/undo_log-postgres.sql). The Seata Go v2.2.0 AT parser rejects some GORM statements containing double-quoted identifiers. The example uses parameterized `@Insert` and `@Update` with simple lowercase names. Use `$1` and `$2` for native PostgreSQL placeholders. Propagate unsupported SQL errors to the transaction boundary.
- For XA, set `mode: xa` in both services. Configure PostgreSQL `max_prepared_transactions` for the expected number of prepared branches. Use XA-capable InnoDB tables for MySQL. Reconcile uncertain outcomes with the coordinator and `pg_prepared_xacts` or `XA RECOVER` before retrying an order.

The examples set `gbl.server.write-timeout: 45s` to allow for delayed coordinator replies and SDK retries. After a disconnect or an uncertain outcome, reconcile the original order with the TC before retrying.

### TCC reservations and confirmation

Place `// @TCC("inventory.reserve")` on a non-generic struct. The CLI generates `seata.RegisterTCC("inventory.reserve", new(inventory))`. To inject dependencies, register the instance yourself before startup. Use one registration method and a unique action name. The CLI also imports scanned subpackages that only declare actions. The struct may be package-private.

```go
type reservation struct {
    OrderId string `tccParam:"orderId"`
}

// @GlobalTransactional
func reserve(id string) error {
    return seata.Try("inventory.reserve", reservation{OrderId: id})
}
```

The [TCC example](https://github.com/gblgo/examples/tree/main/microservices/seata/tcc-service) implements `Prepare(context.Context, any) (bool, error)`, plus `Commit` and `Rollback` with `*seata.BusinessActionContext` as their second argument. These correspond to Try, Confirm and Cancel. Use `seata.CurrentAction(ctx)` during preparation and read tagged values from `ActionContext["orderId"]` in phase two. A negative vote or an error signals failure. Callbacks may run again or on another process. Use durable, idempotent branch records and handle cancellation before preparation and late reservations. Business code owns local writes and compensation.

### Saga workflows and compensation

```yaml
gbl:
  cloud:
    seata:
      enabled: true
      config: seata.yaml
      mode: saga
      saga-resources: [checkout.json]
```

Bind the local service with `seata.RegisterSagaService("checkout", receiver)` before `gbl.Run()`. Call `seata.StartSaga("Checkout", "", orderId, map[string]any{"orderId": orderId})` with an empty tenant to use the SDK default. Start Saga independently of `@GlobalTransactional`. Load trusted definitions only and keep secrets out of task inputs and workflow files.

The [checkout workflow](https://github.com/gblgo/examples/tree/main/microservices/seata/saga-service) reserves stock first. If payment fails, `Catch` routes to `CompensationTrigger` and the SDK calls `Release`. Check the error and the returned instance's `Status()` and `CompensationStatus()` when available. We observed `UN/FA` in v2.2.0 with the default in-memory configuration even after a successful release. GBL preserves the SDK status. The example checks the reservation record before reporting a release.

Default storage cannot recover instances after a restart. Set `saga-config` to a native engine configuration, initialize the SDK state tables and enable persistent storage. Use `seata.ForwardSaga(instanceId, params)` or `seata.CompensateSaga(instanceId, params)` only for reloadable instances. Verify durability, restart recovery and idempotency in your own deployment.

#### Persistent Saga and TC acknowledgements

The [Saga example](https://github.com/gblgo/examples/tree/main/microservices/seata/saga-service) includes a `persistent` profile. Apply `schema-mysql.sql` to a separate MySQL database, copy `saga-store.yaml.example` to a protected location, set `store_dsn` and point `GBL_CLOUD_SEATA_SAGA_CONFIG` to that copy. Run `gbl run . --gbl.profiles.active=persistent`. Use `transport.protocol: seata`, enable `store_enabled`, `tc_enabled` and `saga_branch_register_enable`, and set `"Persist": true` on the workflow. The SDK also loads a working-directory `config.yaml`, which can override these settings.

The v2.2.0 high-level `GlobalReport` is a stub. The adapter uses the official transaction template extension point, `GlobalReportRequest`, SDK codecs and the existing Getty connection. On a missing acknowledgement, check `errors.Is(err, seata.ErrOutcome)` and reconcile with the TC and business records. The persistent workflow explicitly routes `Catch → Release → Rejected` in JSON. A declined payment leaves the workflow at `FA` and the release task at `SU`. This avoids the incorrect `CompensationTrigger` status and coordinator retries observed with this version. The example persists workflow history while inventory remains in memory.

## 选择事务模式

`gbl.cloud.seata.mode` 默认为 `at`。保留 `enabled: true` 和 `config: seata.yaml`，在启动前选择模式。每次变更后重启服务。

| 模式 | 使用场景 | 接入方式 |
| --- | --- | --- |
| `at` | 可通过 SQL 前后镜像撤销的短事务 | MySQL 用 `mysql`，PostgreSQL 用 `pgx`，每个参与库都需要 `undo_log` |
| `xa` | 数据库支持预备事务，能接受二阶段结束前持有锁 | 同样使用 `mysql` 或 `pgx`，无需 `undo_log` |
| `tcc` | 预留、确认和释放由业务定义 | `@TCC` 注册操作，`seata.Try` 在全局事务中执行预留 |
| `saga` | 跨步骤的长事务，每一步独立提交 | 官方 JSON 状态机编排服务与补偿操作 |

### PostgreSQL AT 与 XA

```yaml
gbl:
  datasource:
    enabled: true
    driver: pgx
    dsn: ""
  cloud:
    seata:
      enabled: true
      config: seata.yaml
      mode: at
```

通过 `GBL_DATASOURCE_DSN` 注入连接串。GORM 应导入 `_ "github.com/gblgo/contrib/orm/gorm/postgres"`。只有默认主库使用 SDK 的 AT/XA 驱动。独立使用 `seata.Branch` 时，关闭共享数据源，在 `cloud.seata` 下配置 `postgres-dsn` 或 `mysql-dsn`，二者只能选一个。

- PostgreSQL AT 使用 [undo_log-postgres.sql](https://github.com/gblgo/examples/blob/main/microservices/seata/undo_log-postgres.sql)。Seata Go v2.2.0 的 AT 解析器会拒绝部分带双引号标识符的 GORM SQL。示例使用参数化 `@Insert` 和 `@Update`，表名和列名为简单小写标识符。原生 PostgreSQL SQL 使用 `$1`、`$2` 占位符。遇到不支持的 SQL 时返回错误，避免绕开事务代理。
- 两个服务都改为 `mode: xa` 即可使用 XA。PostgreSQL 需要启用 `max_prepared_transactions` 并为并发预备事务预留容量。MySQL 使用支持 XA 的 InnoDB。全局结果不明确时核对协调器、`pg_prepared_xacts` 或 `XA RECOVER`，不要直接重发订单。

示例设置 `gbl.server.write-timeout: 45s`，为 SDK 等待协调器应答和重试留出时间。HTTP 断开或事务结果未确认时，先核对原订单和 TC 状态，避免重复扣款。

### TCC 预留与确认

在非泛型结构体上声明 `// @TCC("inventory.reserve")`。使用 GBL CLI 构建时会生成 `seata.RegisterTCC("inventory.reserve", new(inventory))`。需要注入依赖时，可在启动前自行调用注册函数。两种注册方式选一种，动作名必须唯一。CLI 会自动导入仅声明 TCC 动作的启动包子包，支持包内私有结构体。

```go
type reservation struct {
    OrderId string `tccParam:"orderId"`
}

// @GlobalTransactional
func reserve(id string) error {
    return seata.Try("inventory.reserve", reservation{OrderId: id})
}
```

[完整 TCC 示例](https://github.com/gblgo/examples/tree/main/microservices/seata/tcc-service)实现 `Prepare(context.Context, any) (bool, error)`，以及 `Commit` 和 `Rollback`，后二者的第二个参数是 `*seata.BusinessActionContext`。三个方法分别对应 Try、Confirm 和 Cancel。准备阶段用 `seata.CurrentAction(ctx)` 读取分支信息，二阶段通过 `ActionContext["orderId"]` 读取带标签的字段。返回 `false` 或错误会报告失败。回调可能重试或在其他进程中执行，生产环境用持久化分支记录保证幂等，处理空回滚和悬挂。普通数据库写入由业务负责提交和补偿。

### Saga 状态机与补偿

```yaml
gbl:
  cloud:
    seata:
      enabled: true
      config: seata.yaml
      mode: saga
      saga-resources: [checkout.json]
```

在 `gbl.Run()` 前用 `seata.RegisterSagaService("checkout", receiver)` 绑定本地服务。以 `seata.StartSaga("Checkout", "", orderId, map[string]any{"orderId": orderId})` 启动流程，第二个参数留空时使用 SDK 默认租户。Saga 独立启动，不嵌套在 `@GlobalTransactional` 内。只加载可信的状态机文件，避免在定义和步骤参数中放入密钥。

[结算状态机](https://github.com/gblgo/examples/tree/main/microservices/seata/saga-service)先预留库存。支付失败时，`Catch` 转入 `CompensationTrigger` 并调用 `Release`。检查返回的错误和非空实例的 `Status()`、`CompensationStatus()`。实测 v2.2.0 默认内存模式在释放成功后仍可能报告 `UN/FA`。GBL 保留 SDK 原始状态，示例核对库存记录后才报告已释放。

默认状态存储不支持重启恢复。可用 `saga-config` 指向官方引擎配置，按 SDK 要求初始化状态表并启用持久化。只有能重新加载实例时，才使用 `seata.ForwardSaga(instanceId, params)` 或 `seata.CompensateSaga(instanceId, params)`。上线前单独验证持久化、重启恢复和幂等性。

#### 持久化 Saga 与 TC 应答

在 [Saga 示例](https://github.com/gblgo/examples/tree/main/microservices/seata/saga-service)中，`persistent` 配置使用独立 MySQL 库。执行 `schema-mysql.sql`，复制 `saga-store.yaml.example` 到受保护的位置，填写 `store_dsn`，将 `GBL_CLOUD_SEATA_SAGA_CONFIG` 指向副本，再运行 `gbl run . --gbl.profiles.active=persistent`。使用 SDK 的 `transport.protocol: seata`，启用 `store_enabled`、`tc_enabled` 和 `saga_branch_register_enable`，状态机根节点设置 `"Persist": true`。避免工作目录中额外的 `config.yaml` 覆盖 SDK 设置。

Seata Go v2.2.0 的高层 `GlobalReport` 尚未实现。适配器通过官方事务模板扩展点，使用 SDK 的 `GlobalReportRequest`、编解码器和现有 Getty 连接报告结果。未收到成功应答时检查 `errors.Is(err, seata.ErrOutcome)`，核对 TC 与业务记录。持久化示例在 JSON 中显式声明 `Catch → Release → Rejected`，支付被拒时流程为 `FA`，释放步骤为 `SU`。这是为了避免此版本 `CompensationTrigger` 的状态误判和 TC 重试。状态机历史入库，示例库存仍是进程内数据。

## Seata Raft · 三节点高可用

Follow the [official Raft deployment guide](https://seata.apache.org/docs/ops/deploy-server-raft/) to provision three Seata servers with the same Raft group. The [order and stock services](https://github.com/gblgo/examples/tree/main/microservices/seata) each use their own `seata-cluster.yaml`. Keep a distinct `application-id` for each service, map both transaction groups to the same Raft group and point `gbl.cloud.seata.config` at this file.

Seata Go v2.2.0 uses comma-separated TC metadata endpoints in `registry.raft.server-addr`. For Seata Server 2.6.0 use its HTTP metadata ports, normally the transaction ports. The Raft peer ports belong in the server configuration. Configure `registry.naming-server` with the NamingServer login endpoint and credentials for the metadata token. Mount a protected copy of the SDK file with the credentials filled in. Keep secrets out of source control.

按[官方 Raft 部署指南](https://seata.apache.org/zh-cn/docs/ops/deploy-server-raft/)部署三个同组的 Seata Server。[订单和库存服务](https://github.com/gblgo/examples/tree/main/microservices/seata)各自使用一份 `seata-cluster.yaml`，保留不同的 `application-id`，将事务组映射到同一个 Raft 组。通过 `gbl.cloud.seata.config` 指向对应文件。

Seata Go v2.2.0 的 `registry.raft.server-addr` 使用英文逗号分隔 TC 元数据地址。Seata Server 2.6.0 默认可使用事务端口访问元数据，Raft 节点之间的通信端口只配置在服务端。`registry.naming-server` 指向获取元数据令牌的登录服务。请通过受保护的配置文件注入用户名和密码，避免将真实凭据提交到仓库。

```yaml
seata:
  application-id: order-service
  tx-service-group: gbl_tx_group
  registry:
    type: raft
    raft:
      server-addr: "127.0.0.1:8091,127.0.0.1:8092,127.0.0.1:8093"
    naming-server:
      server-addr: "127.0.0.1:8081"
      username: ""
      password: ""
  service:
    vgroup-mapping:
      gbl_tx_group: default
  transport:
    protocol: seata
```

Start each service with `gbl run . --gbl.profiles.active=cluster`. The SDK handles discovery and connection updates. When it reports a new leader, GBL asks the SDK's resource manager to register cached AT, XA, TCC and Saga resources there. Check for the registration log in both services before sending a new order. Transactions and trusted inbound XID branches stay on the default MySQL or PostgreSQL primary.

Boot readiness checks the SDK's metadata and resource registration state. It cannot prove quorum or the outcome of an interrupted transaction. Reconcile uncertain orders before retrying. Single-TC `file` mode still works. GBL rejects multiple static addresses for branch participants on this SDK version because phase-two replies can reach the wrong TC.

两个服务分别执行 `gbl run . --gbl.profiles.active=cluster`。发现节点和更新连接由 SDK 负责。SDK 通知主节点变更后，GBL 调用其资源管理器接口，在新主节点登记已缓存的 AT、XA、TCC 和 Saga 资源。等两个服务都记录登记成功日志后再发起新订单。全局事务和受信任的 XID 分支固定使用默认 MySQL 或 PostgreSQL 主库。

Boot 就绪检查反映 SDK 元数据和资源登记状态，无法据此判断集群是否仍有多数节点，或中断的订单是否提交。结果不明确时先核账，避免重复下单。单 TC 的 `file` 模式仍然可用。由于此版本 SDK 可能将二阶段应答发到错误节点，分支参与方配置多个静态 TC 时会拒绝启动。

**Before starting clients**, verify that all three TCs report the same term, leader and set of metadata endpoints. On cold start a leader can be visible before the followers. In a reproduced early shutdown, Seata Go v2.2.0 continued polling the stopped leader because the initial snapshot contained only its address. The [local PowerShell check](https://github.com/gblgo/examples/blob/main/microservices/seata/verify-raft.ps1) reads the official metadata API before client startup. For remote deployments check the same conditions via your authenticated control plane.

**启动客户端前**，确认三个 TC 返回相同的任期、主节点和完整的元数据地址集合。冷启动时可能先看到主节点，再看到跟随节点。实测在成员未报齐时过早停主，Seata Go v2.2.0 仅缓存了旧主地址，持续向失效地址查询。[本地 PowerShell 检查脚本](https://github.com/gblgo/examples/blob/main/microservices/seata/verify-raft.ps1) 通过官方元数据接口核对这些条件。远程部署请通过已认证的管理平面进行相同检查。

### Verify each transaction mode after election

Use `GBL_CLOUD_SEATA_CONFIG` to select the protected Raft configuration for each [example service](https://github.com/gblgo/examples/tree/main/microservices/seata). Keep its existing profile for PostgreSQL AT, PostgreSQL XA, MySQL XA or persistent Saga. TCC needs no additional profile. Wait for `Branch resources registered after a Raft leader change` on each resource manager before submitting new work.

With Seata 2.6.0, NamingServer and Seata Go v2.2.0, all eight service processes re-registered through two leader changes without restarting. The former leader rejoined as a follower before the second outage. PostgreSQL AT and both XA pairs each retained orders 1, 3 and 5 with stock 4. Both AT undo logs drained. Each XA pair then rejected orders 7–10 and committed order 11, leaving stock 3. `XA RECOVER` and `pg_prepared_xacts` showed no prepared branches. The same rollback sequence passed with the stock service using a standalone `seata.Branch` pool for each database.

Seata Go v2.2.0 can retain a rollback flag when an XA connection is reused. In the MySQL drill, repeated rollbacks left a branch `ACTIVE` and the next order returned 503. For `mode: xa`, GBL retires each connection on return to the shared default primary pool or standalone Seata pool. This overrides the idle count and lifetime for that pool and adds connection setup cost. The open connection limit still applies. A checked-out transaction keeps its connection. Replicas, named sources and other modes retain their pool settings.

TCC confirmed odd orders and cancelled even ones. Persistent Saga recorded successful payments and released declined reservations. Verify `Saga release` and `Saga report acknowledged by TC` together. In this run the compensation column was NULL even after release. This first exercise sent new requests before and after election.

### Leader loss during a transaction

With three Seata 2.6.0 TCs and Seata Go v2.2.0, the MySQL and PostgreSQL AT and XA services completed both branches before the leader stopped. Each HTTP 503 left the outcome unconfirmed. All four transactions rolled back. A second run stopped both services before the decision and changed the leader while they were down. Each pair still had two pending branches before restart. After restart, both AT undo tables drained, `XA RECOVER` and `pg_prepared_xacts` were empty, and new orders could commit or roll back.

Seata Go can select an offline metadata address on cold start. If a TC is known to be down, validate the two surviving endpoints with the [recovery check](https://github.com/gblgo/examples/tree/main/microservices/seata) and put the resulting `server-addr` in a protected copy of the client config. Keep all three server peers configured. Restore the full client list after the three views agree. Reconcile the original order and both databases before retrying.

### TCC and Saga after a process restart

The [TCC and Saga demos](https://github.com/gblgo/examples/tree/main/microservices/seata) keep business reservations in memory. This separate crash drill used durable MySQL reservation records and the SDK's MySQL Saga store. TCC received the cancellation callback after restart and released the original reservation. Reloading a completed Saga via `ForwardSaga` preserved its two step records without repeating the demo payment.

**Interrupted Saga compensation did not pass with Seata Go v2.2.0.** The process stopped after `Reserve` succeeded, with `Pay` running. After 60 seconds of SDK retries, explicit compensation still returned a recovery conflict. The workflow stayed at `RU` and the reservation remained held. Reconcile the payment provider, reservation, state history and TC before intervening. Never replay a payment solely because a call failed or clear a recovery lock by hand.

### 验证各事务模式在选主后恢复

通过 `GBL_CLOUD_SEATA_CONFIG` 指向[各示例服务](https://github.com/gblgo/examples/tree/main/microservices/seata)独立保管的 Raft 配置，保留 PostgreSQL AT、PostgreSQL XA、MySQL XA 或持久化 Saga 的运行配置。TCC 无需额外运行配置。每个资源管理器都出现 `Branch resources registered after a Raft leader change` 后，再发新请求。

三个 Seata 2.6.0 协调器与 NamingServer、Seata Go v2.2.0 联调时，原主节点先恢复为跟随节点，再停掉新主节点。连续两次切主，8 个业务进程均未重启，每次都完成重新登记。PostgreSQL AT 和两组 XA 各保留订单 1、3、5，库存为 4。AT 两库撤销日志均清空。两组 XA 随后各连续回滚订单 7 至 10，再成功提交订单 11，库存为 3。`XA RECOVER` 和 `pg_prepared_xacts` 均无遗留预备事务。另将库存服务切换为独立连接池，使用 `seata.Branch` 在两种数据库上复验，连续回滚和后续提交也均通过。

Seata Go v2.2.0 复用 XA 连接时可能保留上一次的回滚标记。MySQL 实测连续回滚后分支仍为 `ACTIVE`，下一笔订单返回 503。配置 `mode: xa` 时，GBL 在连接归还时关闭它，范围仅限共享数据源的默认主库或 Seata 独立连接池。此策略覆盖该池的空闲连接数和连接寿命设置，增加建连开销。最大连接数仍生效，已借出的事务连接不会被中断。读库、命名数据源和其他模式保留原池配置。

TCC 奇数订单确认、偶数订单取消。持久化 Saga 成功支付或在拒付后释放库存。此次释放成功后补偿状态列仍为 NULL，需同时核对 `Saga release` 和 `Saga report acknowledged by TC`。首轮演练在切主前后分别发起新请求。

### 事务执行中途切主

使用三个 Seata 2.6.0 协调器和 Seata Go v2.2.0，在 MySQL 和 PostgreSQL 的 AT、XA 两个分支都已完成第一阶段后停掉主节点。四组请求均返回 503，当时结果未确定，事后核对全部回滚。第二轮在全局决策前停掉订单与库存服务，再停主切换。重启前每组仍有两个待处理分支，重启后 AT 的两库撤销日志清空，`XA RECOVER` 和 `pg_prepared_xacts` 均无遗留，后续提交和回滚正常。

Seata Go 冷启动可能选中已停机的元数据地址。已确认一个节点停机时，先按[示例](https://github.com/gblgo/examples/tree/main/microservices/seata)核对两个存活端点，临时将返回的 `server-addr` 写入客户端私有配置副本。服务端仍保留全部三个成员。待三个节点的元数据一致，再恢复完整的客户端地址列表。重试前核对原订单和两库结果。

### TCC 和 Saga 进程重启

[TCC 和 Saga 示例](https://github.com/gblgo/examples/tree/main/microservices/seata)的业务预留保存在内存中。本次另用 MySQL 持久化业务预留，并启用 SDK 的 MySQL 状态存储。重启后，TCC 收到取消回调并释放原预留。通过 `ForwardSaga` 重新加载已完成的 Saga 后仍只有两条步骤记录，未重复执行示例支付。

**Seata Go v2.2.0 的中断补偿验收未通过。** 在 `Reserve` 成功、`Pay` 执行中时停掉进程，重启后等待 60 秒再显式补偿，SDK 仍提示其他执行者正在恢复，拒绝补偿。状态机仍为 `RU`，预留仍处于占用状态。应先核对支付渠道、业务预留、状态机历史和 TC 决策。不要仅因请求失败而重发支付，也不要手工清除恢复锁。

## GORM and declarative transactions

Enable Seata alongside the [GORM configuration](https://github.com/lutme/contrib/blob/main/orm/gorm/README.md). Use `driver: mysql` or `driver: pgx`. Boot opens the shared pool with the Seata AT or XA driver, and GORM, mappers and `seata.DB()` reuse it. If the application does not reference Seata directly, add `import _ "github.com/gblgo/cloud-alibaba/seata"`. Build with the matching GBL CLI.

```go
// MySQL example. For PostgreSQL AT use the parameterized OrderMapper in the example.
var orders orm.BaseMapper[Order, int64]

// @GlobalTransactional(timeout="15s")
func placeOrder(id int64, quantity int) error {
    if err := orders.Insert(&Order{Id: id, Quantity: quantity}); err != nil {
        return err
    }
    return stock.Deduct(quantity)
}
```

`@GlobalTransactional` uses the configured timeout by default. An explicit timeout must be between 1 second and 2,147,483,647 milliseconds. Synchronous calls reuse the current XID. If the final return value is a non-nil `error`, the initiator requests a rollback. On panic, the generated wrapper lets the SDK handle rollback and then panics again with the original value. The legacy `seata.Global` API converts a panic to an error.

Start the global transaction at the outermost level. Use `@Transactional` inside it to group local writes in one service. You cannot start a new global transaction inside an active local transaction. Participants should verify the caller and XID and report failures to the initiator. Both direct GORM operations and custom SQL must stay within the SQL subset supported by Seata AT.

**Protect database credentials in logs.** SDK v2.2.0 uses the DSN without its query parameters as the resource identifier. This can expose credentials in client and TC logs. Use a dedicated database account with minimal privileges, restrict access to logs and the TC data directory, and redact sensitive values.

## Programmatic transactions

```go
func placeOrder(id int64, quantity int) error {
    return seata.Global("place-order", func() error {
        if err := seata.Branch(func(tx *sql.Tx) error {
            _, err := tx.Exec("INSERT INTO purchase_order (id, quantity) VALUES (?, ?)", id, quantity)
            return err
        }); err != nil {
            return err
        }
        return stock.Deduct(quantity)
    })
}
```

`Global` calls the SDK's `tm.WithGlobalTx` with REQUIRED propagation. Nested synchronous calls join the current transaction. Only the initiator decides whether to commit or roll back. Return downstream errors to the outer callback. If you receive `ErrOutcome`, check the final state in the TC and the business databases before retrying.

`Branch` starts a local transaction under the current XID using the configured SDK AT or XA driver. Keep the callback limited to local SQL. It returns `ErrMissingXId` if no global transaction is active. For regular reads, use the shared pool from `seata.DB()`. AT covers supported SQL executed through the Seata data source with the correct transaction context. External API calls, independent ORM connections and published messages do not roll back automatically.

Read the current identifier with `seata.XId()`. Generated synchronous `@Client` proxies use the current context automatically. Passing a fresh `context.Background()` or starting a detached task loses the global transaction context. Complete all branches before the transaction callback returns.

The SDK uses a process-wide singleton. Restart the service to load SDK configuration changes. Boot releases pools owned by the adapter during shutdown. The SDK's background communication stops when the process exits. Health checks cover local initialization and configured data sources. Run a real transaction to verify end-to-end TC connectivity.

The [order and stock example](https://github.com/lutme/examples/blob/main/microservices/seata/README.md) tests commits, rollbacks, duplicate orders, lost acknowledgments and initiator crashes across two databases.
