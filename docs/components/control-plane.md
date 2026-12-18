# Control plane — architectural internals

Status: designed, not yet implemented. The control plane is cluster metadata
and placement; it must never be on the order ack path.

## Role and boundaries

```mermaid
flowchart LR
    CP["Control plane<br/>symbol registry · config · placement · epochs"]
    PRES["Presence service<br/>participant → gateway/session"]
    GW["Order gateway / market-data services"]
    PODS["Engine pods"]
    OBJ[("Checkpoint object store")]
    K[("Kafka")]

    CP -.->|"watch: symbols, symbol→pod, epoch"| GW
    CP -.->|"watch: leases, symbol config"| PODS
    PRES -.->|"presence lookup"| GW
    PODS -->|"checkpoint PUT/GET"| OBJ
    PODS -->|"projections / WAL fallback"| K
```

Data path (gateways ↔ pods ↔ Kafka/object store) is independent of control
plane availability. Control plane owns metadata, placement leases and client
presence; it does not own order books, WALs, report streams or checkpoints.

## Subsystems

### Symbol registry and configuration

Canonical metadata: symbol, base/quote, status (`trading`/`halted`), tick
size, lot size, min/max quantity, price band. Gateways cache it for stateless
validation (`GET /v1/symbols`); pods consume it for symbol startup/config.
Halt/resume/config changes are sequenced administrative commands on the symbol
actor so they replay and have a `symbol_seq`, rather than out-of-band state
mutations.

### Placement, epochs and leases

- Registry maps `symbol → owning pod` with a monotonically increasing
  `epoch`/lease version.
- One symbol has one writer pod at a time. A move creates a new epoch; the new
  owner claims the lease before serving commands or producing Kafka records.
- Commands carry the gateway's believed epoch; pods reject mismatches with
  `StaleEpoch`. Fencing on WAL/produce paths prevents an old owner from
  mutating state or writing projections after losing ownership.
- Recovery of a moved symbol uses checkpoint object + local WAL tail or Kafka
  fallback (see [engine-pod.md](engine-pod.md)); the new owner must be fenced
  before replaying and accepting commands.

### Presence

`participant → gateway/connection` mapping for private report routing. Updated
on private WebSocket auth/connect/disconnect; queried by a report router or
gateway consumer as described in [order-gateway.md](order-gateway.md). Presence
is intentionally not a durability source: live-only reports tolerate stale
entry/drop; clients reconnect and reconcile via REST.

## Watch and cache model

Gateways and pods hold cached watch snapshots of symbol metadata, placement,
epochs and config. Watches are asynchronous streams (gRPC/HTTP over TCP); loss
of the control plane does not block existing traffic. On reconnect, caches are
refreshed; epochs/leases make stale cached routing safe (the pod rejects stale
epoch commands or the gateway refreshes before retry).

## Placement and failover model

- **Normal ownership:** pod owns symbols in its lease set; gateway routes by
  `(symbol, epoch)`.
- **Pod failure:** symbol lease expires/is reassigned by control plane to a new
  pod with epoch+1. The new owner loads checkpoint and replays local WAL or
  Kafka fallback to the shipped/checkpoint position. Clients retry commands
  with stale epoch, refresh placement, and resubmit with same `request_id`.
- **Split ownership:** fail-stop — old epoch commands/produces are refused by
  fencing; no dual-writer state mutation.
- **Control-plane failure:** matching continues on cached assignments; lease
  renewal/reassignment waits for control plane recovery. Manual/operator
  intervention is acceptable until HA orchestration is designed.

## Consistency model

- Metadata is read-mostly and eventually propagated via watches; placement
  changes are serialized through epochs.
- Epoch ordering is the safety mechanism: a newer epoch blocks older writers;
  clients never dual-write across owners.
- Presence is best-effort/live-only state, not transactional with order
  placement or Kafka.
- Admin actions become commands on the symbol actor so they are ordered with
  submits/cancels and replay deterministically.

## Failure behavior

| Failure | Policy |
| --- | --- |
| Control plane unavailable | Gateways/pods use cached metadata/placement; matching continues |
| Stale gateway cache | Pod rejects stale epoch; gateway refreshes and client retries |
| Old owner after move | Epoch fencing rejects commands/produces |
| Watch gap/reconnect | Refresh snapshot; continue from cached state until then |
| Presence stale | Live-only report drop/reroute; client reconnect/reconcile |

## Not yet implemented / open items

Storage backend, watch transport/versioning, lease timings, failure detector,
HA orchestration, automatic failover, presence store choice and auth/admin
interfaces are deferred until the control-plane slice. The pod currently uses
static symbol lists at startup.
