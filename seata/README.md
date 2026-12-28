# GBL Cloud Alibaba Seata

The `github.com/gblgo/cloud-alibaba/seata` module uses the [Apache Seata Go SDK](https://github.com/apache/incubator-seata-go/tree/v2.2.0) v2.2.0. Seata Server coordinates global transactions. The SDK manages transactions, proxies MySQL data sources in AT mode, registers branches and handles the second phase. GBL loads the configuration at startup and propagates the transaction identifier (XID) through the request context and declarative HTTP clients.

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
* Create an [undo_log table](https://github.com/lutme/examples/blob/main/microservices/seata/undo_log.sql) in each database that participates in AT mode. For a shared data source, set `GBL_DATASOURCE_DSN` and remove `mysql-dsn` from the example. Without a shared data source, the legacy `GBL_CLOUD_SEATA_MYSQL_DSN` setting can supply a dedicated pool for `seata.Branch`. A service that only starts transactions can omit the data source.
* `participants` lists the downstream services that receive the SDK's `TX_XID` header automatically. Enable `accept-xid: true` only on trusted internal services. Public entry points ignore incoming XIDs by default. Participants must authenticate the caller before writing to the database. An XID alone does not prove the caller's identity.

## GORM and declarative transactions

Enable Seata alongside the [GORM configuration](https://github.com/lutme/contrib/blob/main/orm/gorm/README.md). Keep `gbl.datasource.driver: mysql`. Boot opens the shared pool with the Seata AT driver, and GORM, mappers and `seata.DB()` reuse it. If the application does not reference Seata directly, add `import _ "github.com/gblgo/cloud-alibaba/seata"`. Build with the matching GBL CLI.

```go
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

`Branch` starts a local transaction under the current XID using the SDK's `seata-at-mysql` driver. Keep the callback limited to local SQL. It returns `ErrMissingXId` if no global transaction is active. For regular reads, use the shared pool from `seata.DB()`. AT covers supported SQL executed through the Seata data source with the correct transaction context. External API calls, independent ORM connections and published messages do not roll back automatically.

Read the current identifier with `seata.XId()`. Generated synchronous `@Client` proxies use the current context automatically. Passing a fresh `context.Background()` or starting a detached task loses the global transaction context. Complete all branches before the transaction callback returns.

The SDK uses a process-wide singleton. Restart the service to load SDK configuration changes. Boot releases pools owned by the adapter during shutdown. The SDK's background communication stops when the process exits. Health checks cover local initialization and configured data sources. Run a real transaction to verify end-to-end TC connectivity.

The [order and stock example](https://github.com/lutme/examples/blob/main/microservices/seata/README.md) tests commits, rollbacks, duplicate orders, lost acknowledgments and initiator crashes across two databases. Run `go test -race ./...` and `go vet ./...` from this module.
