# 5. Cassandra: one leaderless ring, two data centers

One Cassandra ring whose nodes are spread over two Cassandra data centers, three nodes each, `NetworkTopologyStrategy`
with three replicas per DC. There is no primary: every node accepts writes. This is **leaderless replication**, and
it is the design that needs the least from PetSet's neighbors: no promotion, no election, no controller step.

```mermaid
flowchart LR
  app([application<br/>CattleSet]) -->|"LOCAL_QUORUM, local DC"| A1
  subgraph A["dc-a (Member), Cassandra DC dca"]
    A1[("cassandra-0<br/>seed")] --- A2[("cassandra-1")] --- A3[("cassandra-2")]
  end
  subgraph B["dc-b (Member), Cassandra DC dcb"]
    B1[("cassandra-3<br/>seed")] --- B2[("cassandra-4")] --- B3[("cassandra-5")]
  end
  A1 <== "gossip and replica writes<br/>to both DCs" ==> B1
  subgraph W["dc-w (Arbiter): no pod"]
    E["third vote of the failover controller only"]
  end
```

## When to use it

- The engine is Cassandra and you want both data centers able to take writes at any time, with the application
  choosing the consistency per request.
- `LOCAL_QUORUM` keeps each DC serving when the other is gone, and neither DC needs a third location for its own
  availability. (The failover controller still wants a third vote if it must move something else, such as the
  application tier; the database does not.)
- Use `EACH_QUORUM` for the writes you cannot lose: each acknowledgment waits for a quorum in both DCs, so it also
  fails while a DC is down. That is the price of zero loss.
- Not for strict serializable transactions across DCs; Cassandra's LWT and its consistency levels are a different
  model from the other four designs.

The application tier is a CattleSet (see `kubeops.dev/cattleset` `design/`). Because Cassandra needs no role change,
the CattleSet may run in both DCs at once (active-active), each talking to its local DC.

## What PetSet does, and what it does not

| Concern | Who does it |
|---|---|
| Six pods in two clusters, stable names, a claim each | PetSet + PlacementPolicy |
| Recreate a pod of the surviving DC while the other is down | PetSet, **with `Parallel` only** (webhook warns otherwise) |
| Join the first six nodes one at a time (Cassandra refuses concurrent bootstraps) | the pod script (`cassandra-entry.sh` waits for the previous ordinal) |
| Data center and rack name, seeds | the pod script, from the ConfigMap |
| Replicate to both DCs, hinted handoff, read repair, anti-entropy | **Cassandra itself** (`nodetool repair` on a schedule) |
| Fail over, promote, fence | nothing: there is no role |
| Replacing a dead node, decommissioning, rebuild after a long outage | a database operator. Not designed here. |
| Namespace, Services, ConfigMaps on each Member | ManifestWork, written by you |
| Cross-cluster pod network and DNS (gossip needs both) | slice or mesh. Not PetSet. |

Needs open PR 69 (`initialActiveDC`) and open PR 66 (`slice` optional) for the policy; the ring does not use an active DC.

### Manifests

<!-- manifest: 05-cassandra/00-placement.yaml -->
```yaml
# Hub cluster. ONE Cassandra ring with two data centers (Cassandra's own meaning of the
# word), three nodes each: pods 0-2 in dc-a ("dca"), pods 3-5 in dc-b ("dcb"). dc-w is
# the third vote for the failover controller only. The ring itself needs no third vote:
# each DC keeps serving at LOCAL_QUORUM when the other is gone.
apiVersion: apps.k8s.appscode.com/v1
kind: PlacementPolicy
metadata:
  name: cassandra
spec:
  clusterSpreadConstraint:
    distributionRules:
      - clusterName: dc-a
        role: Member
        replicaIndices: [0, 1, 2]
      - clusterName: dc-b
        role: Member
        replicaIndices: [3, 4, 5]
      - clusterName: dc-w
        role: Arbiter
    failoverPolicy:
      mode: TwoDC
      initialActiveDC: dc-a
      failoverGroupRef:
        name: cassandra
---
apiVersion: apps.k8s.appscode.com/v1
kind: FailoverGroup
metadata:
  name: cassandra
```

<!-- manifest: 05-cassandra/20-petset.yaml -->
```yaml
# Hub cluster.
apiVersion: apps.k8s.appscode.com/v1
kind: PetSet
metadata:
  name: cassandra
  namespace: demo
spec:
  distributed: true
  replicas: 6
  serviceName: cassandra-pods
  # Parallel: the entrypoint orders the first start itself, and a surviving DC must be
  # able to recreate its pods while the other DC is down.
  podManagementPolicy: Parallel
  podPlacementPolicy:
    name: cassandra
  selector:
    matchLabels:
      app: cassandra
  template:
    metadata:
      labels:
        app: cassandra
    spec:
      terminationGracePeriodSeconds: 120
      containers:
        - name: cassandra
          image: cassandra:5.0
          command: ["bash", "/scripts/cassandra-entry.sh"]
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
          ports:
            - name: cql
              containerPort: 9042
            - name: storage
              containerPort: 7000
          readinessProbe:
            exec:
              command: ["cqlsh", "127.0.0.1", "-e", "select now() from system.local"]
            periodSeconds: 15
            timeoutSeconds: 10
          volumeMounts:
            - name: data
              mountPath: /var/lib/cassandra
            - name: scripts
              mountPath: /scripts
            - name: conf
              mountPath: /etc/cassandra-dcdr
      volumes:
        - name: scripts
          configMap:
            name: cassandra-scripts
            defaultMode: 0755
        - name: conf
          configMap:
            name: cassandra-conf
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 5Gi
```

Supporting objects, per Member: [10-support.yaml](manifests/05-cassandra/10-support.yaml) (Services, topology,
`cassandra-entry.sh`).

## Unplanned DC loss

Nothing is done. The surviving DC keeps serving `LOCAL_QUORUM` reads and writes (two of its three replicas). Clients
of the lost DC must move to the surviving DC's nodes (a driver with a second contact point or `DCAwareRoundRobin`
with a remote fallback does it). Writes at `EACH_QUORUM` fail while the other DC is down.

## Planned switchover

Nothing moves. Point clients (or the CattleSet) at the other DC. Run `nodetool repair` first if you need the data to
be identical now rather than eventually.

## Failback

Start the lost DC. Its nodes keep their data, rejoin the ring, receive the hints the survivors stored (for up to
`max_hint_window`, 3 hours by default) and converge by read repair and anti-entropy repair. A DC that was down
longer than the hint window needs `nodetool repair` on every node, and longer than `gc_grace_seconds` (10 days by
default) needs a rebuild or deleted data can come back.

## What was measured

All figures are from the real two-cluster kind runs described under "Verified": a `LOCAL_QUORUM` writer and an
`EACH_QUORUM` writer in `dca` at 50 inserts a second.

- Power off `dc-a` (three nodes): the first acknowledged `LOCAL_QUORUM` write in `dcb` (a client started in `dcb` at
  once) 2.3 s after the kill. No promotion, no election, no controller.
- Loss: the `LOCAL_QUORUM` writer had been told 1097 ids were committed and the `EACH_QUORUM` writer 1081; 0 of either
  were missing in `dcb`.
- `EACH_QUORUM` while a DC is down: a writer started in `dcb` had 301 of 301 attempts fail, 0 acknowledged. This is the
  price of zero loss.
- Return of `dc-a`: the ring was whole (6 of 6 `UN`) 63.8 s after the node was started. `dca` then converged by hints: a
  writer in `dcb` had 4119 ids that `dca` lacked 15 s after, about 40 after 30 s (the writer was still running),
  and after `nodetool repair` every acknowledged id (12362) was present at `ALL` (12377 found, 0 acknowledged but missing).
- Failback: nothing moves. Clients went back to `dca`; 14 of 1175 acknowledged writes were not yet visible in `dcb` 25 s
  later (the lag window, while the writer was still running), and at `ALL` after the writer stopped: 14492 ids, 0
  acknowledged but missing.

## Limits

- **`LOCAL_QUORUM` acknowledges before the other DC has the write.** A DC lost for good loses that window; the
  run measures what was readable in the survivor. `EACH_QUORUM` closes it and gives up availability while a DC is
  down.
- Concurrent writes to the same key from both DCs resolve by timestamp (last write wins). Design the data model for it.
- A DC down longer than the hint window or `gc_grace_seconds` needs repair or rebuild (see Failback).
- Cassandra is memory hungry: six JVMs on the test host needed tuned heaps (`MAX_HEAP_SIZE=512M`).
- Pod readiness in PetSet is the last ManifestWork feedback; a lost Member keeps its last "Ready".
- Not a hardening guide: no authentication, no encryption between nodes.

## Verified, and not verified

Every number below is from a run on three real kind clusters (`petset-hub`, `petset-dc-a`, `petset-dc-b`) with real OCM,
the petset controller and webhooks built from this branch, and the design's own manifests, on 2026-12-30. Script:
`hack/dcdr/k8s/05-cassandra.sh`; test bed: `hack/dcdr/setup.sh`. "Power off a Member" means `docker kill` of its node container.

**Real:** kind, OCM (`clusteradm`, ManifestWork delivery), PetSet controller and webhooks, PlacementPolicy, the images
and pod scripts in the manifests, the loss of a whole Member cluster, its return from its own disks.

**Played** (a production site has real components; none is PetSet's job): only the clients' choice of data center (the script starts the writer where it should run); there is no controller step; the cross-cluster pod network (static routes
between the node containers) and `*.svc.slice.local` DNS (one dnsmasq, synced from the pods of all three clusters), and
the failover controller's Lease, which was never run (its decisions are the script's steps).

The first start needs the nodes to join one at a time; the pod script enforces it and the ring formed (6 of 6 `UN`)
with no intervention. Cassandra memory was tuned down for the test (`MAX_HEAP_SIZE=512M`).

**Not verified:** nodes down longer than `max_hint_window` or `gc_grace_seconds`; replacing a dead node; a partition
(split ring with both DCs writing the same keys, last write wins); `LOCAL_SERIAL` and lightweight transactions; TLS and
authentication; the Cassandra operator.
