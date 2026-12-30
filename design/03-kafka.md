# 3. Kafka: two independent clusters, MirrorMaker 2 between them

A three-node KRaft cluster (broker and controller in one process) in each DC, never spanning the WAN, and one
MirrorMaker 2 copying from the active cluster to the passive one. This is **asynchronous mirroring**: two
clusters, two sets of offsets, a copy that lags.

```mermaid
flowchart LR
  app([producers and consumers<br/>CattleSet, see cattleset/design]) --> m{{"active DC marker<br/>(Lease, dr-controlplane)"}}
  m -->|bootstrap servers| A1
  subgraph A["dc-a (Member), active: KRaft cluster 5L6g..."]
    A1[("kafka-0")] --- A2[("kafka-1")] --- A3[("kafka-2")]
    MA["mm2-0<br/>idle while dc-a is active"]
  end
  subgraph B["dc-b (Member), passive: KRaft cluster q1Sh..."]
    B1[("kafka-3")] --- B2[("kafka-4")] --- B3[("kafka-5")]
    MB["mm2-1<br/>mirrors dc-a to dc-b"]
  end
  A1 -. "records, topic configs, group offsets" .-> MB
  MB ==> B1
  subgraph W["dc-w (Arbiter): no pod"]
    E["third etcd vote of the failover controller"]
  end
  E -. Lease .-> A
  E -. Lease .-> B
```

## When to use it

- The engine is Apache Kafka and the two data centers are far apart. One KRaft quorum across the WAN would put a
  consensus round and `min.insync.replicas=2` acknowledgments on the WAN for every produce request, and a partition
  would stop one side. Two clusters keep each DC's produce path local.
- You accept losing the un-mirrored tail on an unplanned DC loss (MM2 is asynchronous), and consumers that may see
  a record twice after the move (offset sync lags the consumer). Both are measured below.
- You do not want a stretched cluster. A stretched cluster is possible with three locations and rack-aware
  replication; it is not this design.

The application tier is a CattleSet (see `kubeops.dev/cattleset` `design/`); its FailoverGroup `dependsOn` `kafka`.

## What PetSet does, and what it does not

| Concern | Who does it |
|---|---|
| Six broker pods (three per DC) and two MM2 pods, stable names, a claim per broker | PetSet + PlacementPolicy (two PetSets, two policies, one failover group) |
| Recreate a pod of the surviving DC while the other is down | PetSet, **with `Parallel` only** (webhook warns otherwise) |
| Form each KRaft quorum, elect controller and partition leaders | **Kafka itself**. The pod script only derives the node id, the voter list and the cluster id from the pod name. |
| Run exactly one mirror, in the passive DC, and stop it when its DC becomes active | `mm2-entry.sh` reads the marker. A database or platform operator in production; played here by the script. |
| Say which DC is active | failover controller (dr-controlplane), not PetSet |
| Re-point clients to the other cluster | the application tier (CattleSet) or a DNS name the controller moves. Not PetSet. |
| Rebuild a returning cluster as a mirror of the new active one | an operator or a human (delete stale topics, flip the marker). Played here. |
| Namespace, Services, ConfigMaps on each Member | ManifestWork, written by you |
| Cross-cluster pod network and DNS | slice or mesh. Not PetSet. |

Needs open PR 69 (`initialActiveDC`) and open PR 66 (`slice` optional).

### Manifests

<!-- manifest: 03-kafka/00-placement.yaml -->
```yaml
# Hub cluster. Two INDEPENDENT Kafka clusters, one per DC: pods 0-2 in dc-a, pods 3-5 in
# dc-b (the "kafka" PetSet). One MirrorMaker 2 pod per DC (the "mm2" PetSet): mm2-0 in dc-a,
# mm2-1 in dc-b; only the one in the PASSIVE DC mirrors. dc-w is the third vote for the
# failover controller (Arbiter: no pod). Both policies share one failover group.
apiVersion: apps.k8s.appscode.com/v1
kind: PlacementPolicy
metadata:
  name: kafka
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
        name: kafka
---
apiVersion: apps.k8s.appscode.com/v1
kind: PlacementPolicy
metadata:
  name: kafka-mm2
spec:
  clusterSpreadConstraint:
    distributionRules:
      - clusterName: dc-a
        role: Member
        replicaIndices: [0]
      - clusterName: dc-b
        role: Member
        replicaIndices: [1]
      - clusterName: dc-w
        role: Arbiter
    failoverPolicy:
      mode: TwoDC
      initialActiveDC: dc-a
      failoverGroupRef:
        name: kafka
---
apiVersion: apps.k8s.appscode.com/v1
kind: FailoverGroup
metadata:
  name: kafka
```

<!-- manifest: 03-kafka/20-petset.yaml -->
```yaml
# Hub cluster.
apiVersion: apps.k8s.appscode.com/v1
kind: PetSet
metadata:
  name: kafka
  namespace: demo
spec:
  distributed: true
  replicas: 6
  serviceName: kafka-pods
  podManagementPolicy: Parallel
  podPlacementPolicy:
    name: kafka
  selector:
    matchLabels:
      app: kafka
  template:
    metadata:
      labels:
        app: kafka
    spec:
      securityContext:
        fsGroup: 1000
      containers:
        - name: kafka
          image: apache/kafka:3.9.1
          command: ["bash", "/scripts/kafka-entry.sh"]
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
          ports:
            - name: client
              containerPort: 9092
            - name: controller
              containerPort: 9093
          readinessProbe:
            tcpSocket:
              port: 9092
            periodSeconds: 5
          volumeMounts:
            - name: data
              mountPath: /var/lib/kafka/data
            - name: scripts
              mountPath: /scripts
            - name: conf
              mountPath: /etc/kafka-dcdr
      volumes:
        - name: scripts
          configMap:
            name: kafka-scripts
            defaultMode: 0755
        - name: conf
          configMap:
            name: kafka-conf
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 5Gi
---
apiVersion: apps.k8s.appscode.com/v1
kind: PetSet
metadata:
  name: mm2
  namespace: demo
spec:
  distributed: true
  replicas: 2
  serviceName: mm2-pods
  podManagementPolicy: Parallel
  podPlacementPolicy:
    name: kafka-mm2
  selector:
    matchLabels:
      app: mm2
  template:
    metadata:
      labels:
        app: mm2
    spec:
      containers:
        - name: mm2
          image: apache/kafka:3.9.1
          command: ["bash", "/scripts/mm2-entry.sh"]
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
          ports:
            - name: connect
              containerPort: 8083
          readinessProbe:
            exec:
              command: ["bash", "-c", "true"]
            periodSeconds: 10
          volumeMounts:
            - name: scripts
              mountPath: /scripts
            - name: conf
              mountPath: /etc/kafka-dcdr
            - name: active
              mountPath: /etc/kafka-active
      volumes:
        - name: scripts
          configMap:
            name: kafka-scripts
            defaultMode: 0755
        - name: conf
          configMap:
            name: kafka-conf
        - name: active
          configMap:
            name: kafka-active
```

Supporting objects, per Member: [10-support.yaml](manifests/03-kafka/10-support.yaml) (Services, topology, the two
pod scripts) and [15-active-dc.yaml](manifests/03-kafka/15-active-dc.yaml) (the marker).

Two PetSets share one failover group: `kafka` (6 pods) and `mm2` (2 pods, one per DC). `IdentityReplicationPolicy`
keeps topic names the same on both sides, so a consumer needs no renaming after the move; the price is that the
mirror direction must never be reversed while the other direction is live (a loop), which the marker enforces.

## Unplanned DC loss

1. The failover controller moves the Lease to `dc-b` and writes `dc-b` into the marker of `dc-b`. `mm2-1` sees that
   its own DC is now active and stops mirroring.
2. Producers and consumers use the `dc-b` bootstrap servers. There is no promotion: cluster B was always writable,
   and its mirrored topics are ordinary topics.
3. Consumer groups resume from the offsets MM2 synced (`sync.group.offsets`), so they re-read a little (duplicates)
   rather than skipping.

## Planned switchover

Stop producers on the active cluster, wait until the end offsets of the two clusters match (mirror lag 0), then flip
the markers. MM2 keeps its source offsets in an internal topic on the target; the reverse direction's stale copy (`mm2-offsets.dca.internal` on B when returning to `dc-a`) has
to be deleted first, or the new mirror resumes from an old position and copies the tail again. Zero records are lost because nothing is
produced between the drain and the flip.

## Failback

A returning cluster holds records the survivors never received (the stranded tail) and topics that diverged
afterwards. Do not mirror into it. `mm2-0` stays idle while its marker says its DC is active, which is what a stale
marker says. Decide what to do with the tail (extract it, or accept the loss), delete the stale topics, then flip the
marker of the returning DC to the new active one, with the `backfill` key set (an empty cluster must be copied from the beginning): `mm2-0` mirrors the active cluster back into it. Remove `backfill` when the copy is done, so a later restart resumes instead of replaying. When it has
caught up, do a planned switchover to move the active role home.

## What was measured

All figures are from the real two-cluster kind runs described under "Verified", a producer at 50 records a second
with `acks=all`. RTO excludes failure detection, which the played controller does at once; a real controller adds
its Lease timeout. The marker reaches a pod through a ManifestWork and the kubelet's ConfigMap sync, which is part of
the failback figure.

- Power off `dc-a` (three brokers and `mm2-0`): the first acknowledged write on cluster B, after the played client
  re-point, 2.4 s after the kill. There is no promotion step.
- Loss: producer `p1` (`acks=all`, 50 a second) had 1599 acknowledged records on A; 0 absent on B. Not forced: a
  non-zero un-mirrored tail (the mirror was never behind on this link).
- Consumer group `g1` resumed on B from the offsets MM2 had synced: it re-read **55 records** it had already consumed
  (at-least-once) and missed none.
- Return of `dc-a`: its brokers came back with their data; `mm2-0` stayed idle (stale marker). A holds 0 records B lacks.
- Rebuild of A as a mirror of B (delete the stale topic, marker with `backfill`): A and B both 3099 records, identical.
- Failback by planned switchover: producers stopped, end offsets equal (3099/3099), markers flipped; first
  acknowledged write on A 72.7 s later, of which about 70 s is the fixed wait for the markers to reach the pods and for
  `mm2-1` to restart. The mirror A to B had then caught up 66.7 s after the first write on A (3000 new records).
- Final: A 6099 records, B 6099, 0 duplicates on either side, 0 on one side but not the other.

## Limits

- **An unplanned loss loses the un-mirrored tail.** MM2 has no synchronous mode. The size of the tail is the mirror
  lag at the failure; monitor it (`kafka-get-offsets` on both sides) and decide what lag you can accept.
- **Consumers see duplicates after the move**, because offset sync is periodic. Consumers must be idempotent.
- **A stale marker does not fence a partition.** If the old active DC is still alive but cut off, producers
  pointed at it keep writing to the wrong cluster. Fencing is the failover controller's Lease check, not this design.
- **A planned switchover must wait for the mirror to run.** With `offset.reset = latest`, a record written to the new
  active cluster before `mm2` on the passive side is reading is never copied to it. A rerun with a slower `mm2-1` lost 258
  of the 3000 records produced right after the markers were flipped; the test now waits until the mirrored heartbeat
  topic advances before producers resume.
- **Mirroring is at-least-once.** Every marker change restarts `mm2`, and a restart can copy the records after the last
  offset commit again. One run of five ended with one record present twice on both clusters (the producer had been
  acknowledged once); the test bounds duplicates by one commit interval of its writers and requires that none is lost.
- Mirror direction reversal with `IdentityReplicationPolicy` can loop. The marker allows exactly one mirror; the
  planned switchover resets the reverse offsets topic. Do not run both directions.
- Transactions and exactly-once do not survive the move: transactional state and producer ids are per cluster.
- Two clusters and two votes cannot fail over automatically; see the README on the third vote.
- Pod readiness in PetSet is the last ManifestWork feedback; a lost Member keeps its last "Ready".
- Not a hardening guide: plaintext listeners, no ACLs.

## Verified, and not verified

Every number below is from a run on three real kind clusters (`petset-hub`, `petset-dc-a`, `petset-dc-b`) with real OCM,
the petset controller and webhooks built from this branch, and the design's own manifests, on 2026-12-30. Script:
`hack/dcdr/k8s/03-kafka.sh`; test bed: `hack/dcdr/setup.sh`. "Power off a Member" means `docker kill` of its node container.

**Real:** kind, OCM (`clusteradm`, ManifestWork delivery), PetSet controller and webhooks, PlacementPolicy, the images
and pod scripts in the manifests, the loss of a whole Member cluster, its return from its own disks.

**Played** (a production site has real components; none is PetSet's job): the client re-pointing and the marker writes (by the script); producers, consumers and topic tools ran inside a broker pod; the cross-cluster pod network (static routes
between the node containers) and `*.svc.slice.local` DNS (one dnsmasq, synced from the pods of all three clusters), and
the failover controller's Lease, which was never run (its decisions are the script's steps).

**Two defects the real runs found, both fixed in the manifests:**

1. With `consumer.auto.offset.reset = latest` a rebuilt (empty) cluster stayed empty: the source held 3111 records and
   0 were copied. The marker ConfigMap now carries an optional `backfill` key, read at each mirror launch, that
   selects `earliest` for the one-off rebuild.
2. With `earliest` as the default, the planned switchover replayed the whole topic into the other cluster (1500
   duplicates). The planned switchover must delete the stale offsets topic of the **reverse** flow
   (`mm2-offsets.dca.internal` on B), not `mm2-offsets.dcb.internal` as first written, and the default is `latest`.

**Not verified:** a non-zero un-mirrored tail; consumers with transactions; a partition; MM2 at larger volumes; more than
one topic; ACLs and TLS; Strimzi or the Kafka operator.
