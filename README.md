# ledgerd

A small double-entry ledger service in Go. It answers one question carefully: when a client is told a transfer succeeded, what has to be true for that to survive a crash, a retry and a broker outage?

Standard library only.

## Guarantees

| Guarantee | How | Test |
| --- | --- | --- |
| An acknowledged transfer survives a process crash | Write-ahead journal, fsync before reply | `TestRecoversPrefixAtEveryCut` cuts the log at every byte |
| A retried request moves money once | Idempotency key stored in the same journal record as the transfer | `TestSameKeyMovesMoneyOnce`, including across a restart |
| Money is never created or destroyed | One record debits and credits; a single writer orders everything | `TestInvariantsUnderConcurrencyAndRestart` |
| A failed disk write is never acknowledged | Balances change only after fsync; the service then refuses writes | `TestStorageFailureIsNeverAcknowledged` |
| Events are delivered in order, at least once | The journal is the outbox, so there is no dual write | `TestDeliversInOrderThroughFailuresAndRestart` |

## Design

```
HTTP ──> queue ──> single writer ──> journal (one fsync per batch) ──> in-memory state ──> reply
                                              │
                                              └──> relay ──> Publisher (at least once, ordered)
```

- **Group commit.** Concurrent requests share an fsync. The writer takes whatever is queued, validates it as a batch against a staged copy of the affected accounts, then makes it durable in one call.
- **Ports.** `ledger` depends on a `Journal` interface and `relay` on `Source`, `Publisher` and `Cursor`, so storage and brokers can be replaced and failures injected in tests.
- **Fail closed.** After a failed fsync the on-disk state is unknown, so the journal refuses further writes until a restart replays it.

The reasoning is in [docs/adr](docs/adr).

## Run

```sh
go run ./cmd/ledgerd -data ./data

curl -XPOST localhost:8080/v1/accounts -d '{"id":"world","currency":"INR","overdraft":true}'
curl -XPOST localhost:8080/v1/accounts -d '{"id":"asha","currency":"INR"}'
curl -XPOST localhost:8080/v1/transfers -H 'Idempotency-Key: pay-1' -d '{"from":"world","to":"asha","amount":50000}'
curl localhost:8080/v1/accounts/asha
```

Amounts are integers in minor units. `50000` is ₹500.00.

## Benchmark

`go test -bench . -benchtime 2s ./internal/ledger`, on a laptop (Core i5-13420H, Windows 11), in process and without HTTP:

| Concurrent callers | Transfers per second |
| ---: | ---: |
| 1 | 3,461 |
| 64 | 51,551 |
| 512 | 157,076 |

The gap between the first and last rows is group commit. Results depend heavily on the disk and on whether it honours flushes.

## Limits

- One node. There is no replication, so losing the disk loses the ledger.
- All transfers and keys stay in memory, and startup replays the whole journal. Snapshots would fix both.
- `LogPublisher` stands in for a broker. A Kafka publisher would implement the same one-method interface.
- No authentication. It listens on localhost by default.
