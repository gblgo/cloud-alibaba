# GBL Cloud Alibaba Seata

独立模块 `github.com/gblgo/cloud-alibaba/seata` 使用 [Apache Seata Go SDK](https://github.com/apache/incubator-seata-go/tree/v2.2.0) v2.2.0。全局事务由 Seata Server 协调。SDK 提供事务管理、MySQL AT 数据源代理、分支注册和二阶段处理。GBL 负责启动配置、请求上下文和声明式 HTTP 调用的 XID 传递。

## 启动

启用服务需要在 Go 源文件中导入本模块。业务入口仍为 `gbl.Run()`。模块按 Boot 的 `gbl.cloud.seata.enabled` 开关初始化。以下是发起方的 `application.yaml` 片段。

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

* `config` 指向官方 SDK 的配置文件，相对路径按启动目录解析。示例通过 `registry.type: file` 直连 TC。配置见[订单服务](../../examples/microservices/seata/order-service/seata.yaml)。
* `timeout` 设置全局事务的超时预算，默认 30 秒。发起业务同时受请求取消和超时约束。事务结束由 SDK 处理，RPC 等待和重试遵循 SDK 设置。
* 每个参与 AT 的业务库都要有 [undo_log](../../examples/microservices/seata/undo_log.sql)。使用共享数据源时通过 `GBL_DATASOURCE_DSN` 注入连接串，并删除示例中的 `mysql-dsn`。未启用共享数据源时，旧版 `GBL_CLOUD_SEATA_MYSQL_DSN` 仍可为 `seata.Branch` 配置专用池。纯事务发起方可省略数据源。
* `participants` 是允许自动传递官方 `TX_XID` 请求头的下游服务名。只给可信的内部服务开启 `accept-xid: true`。公网入口默认忽略传入的 XID。参与方应在写库前校验调用者身份，XID 本身不能作为凭据。

## GORM 和声明式事务

在 [GORM 配置](../../contrib/orm/gorm/README.md) 上启用 Seata。保持 `gbl.datasource.driver: mysql`，Boot 会用官方 AT 驱动打开共享池。GORM、Mapper 和 `seata.DB()` 复用该池。业务代码没有直接引用 Seata 时，加上 `import _ "github.com/gblgo/cloud-alibaba/seata"`。使用配套的 GBL CLI 构建。

```go
var orders orm.BaseMapper[Order, int64]

// @GlobalTransactional(timeout="15s")
func placeOrder(id int64, quantity int) error {
    if err := orders.Insert(&Order{ID: id, Quantity: quantity}); err != nil {
        return err
    }
    return stock.Deduct(quantity)
}
```

`@GlobalTransactional` 默认使用配置的超时，显式超时取值为 1 秒到 2147483647 毫秒。同步调用复用当前 XID。最后一个返回值为非 nil 的 `error` 时，发起方请求回滚。发生 panic 时，注解会在 SDK 处理回滚后再次抛出原始值。旧版 `seata.Global` 保持将 panic 转为错误的行为。

全局事务应在最外层启动，内部可用 `@Transactional` 包住同一服务中的多条本地写入。已开启本地事务时不能再新建全局事务。参与方应验证身份和 XID 并将失败告知发起方。GORM 直接操作和自定义 SQL 需符合 Seata AT 的 SQL 支持范围。

**日志注意事项**　当前 SDK v2.2.0 将去掉查询参数的 DSN 用作资源标识，可能在客户端和 TC 日志中包含数据库凭据。请使用独立的低权限数据库账号，限制日志和 TC 数据目录的访问并对日志脱敏。

## 函数式调用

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

`Global` 调用官方 `tm.WithGlobalTx`，采用 REQUIRED 传播。同步嵌套调用沿用当前事务，只有发起方决定全局提交或回滚。把错误返回给外层，避免吞掉下游失败。若返回 `ErrOutcome`，请在 TC 和业务库核对最终状态后再决定是否重试。

`Branch` 在当前 XID 下通过官方 `seata-at-mysql` 驱动启动一个本地事务。回调只负责本地 SQL。没有全局事务时返回 `ErrMissingXID`。普通读操作可通过 `seata.DB()` 获取共享连接池。只有使用 Seata 数据源和正确事务上下文的受支持 SQL 才受 AT 管理。外部接口、普通 ORM 连接和消息发送不会自动回滚。

`seata.XID()` 可在事务内读取标识。生成的同步 `@Client` 代理自动使用当前上下文。显式传入自建的 `context.Background()` 或脱离请求的异步任务不会继承全局事务。应在事务回调返回前完成所有分支。

SDK 使用进程级单例，实例重启时加载新的 SDK 配置。Boot 停机时释放适配器持有的连接池，SDK 后台通信随进程退出。健康检查验证本地启动状态及已配置的数据源连接，TC 的端到端可用性由实际事务验证。

[订单和库存示例与双库故障测试](../../examples/microservices/seata/README.md)覆盖提交、回滚、重复订单、回执丢失和发起方崩溃。模块自身可执行 `go test -race ./...` 和 `go vet ./...`。
