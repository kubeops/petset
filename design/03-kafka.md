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

How `mm2-entry.sh` launches MirrorMaker 2 matters as much as the marker:

- **`--clusters <own DC alias>`.** Heartbeats are on by default, and MirrorMaker 2 then builds a herder for BOTH
  directions of a pair (`MirrorMakerConfig.clusterPairs`, "a herder is created even if `x->y.enabled=false`"). Without
  `--clusters`, `mm2-0` also ran a `dca->dcb` herder that joined the Connect group `dca-mm2` on cluster B, the group
  `mm2-1` owns, and `mm2-1` ran a `dcb->dca` herder on cluster A. A herder acts on whatever connector config the
  group's config topic holds, and only a herder that BECOMES leader rewrites that config, once, without a retry.
  `--clusters dcb` on `mm2-1` leaves exactly one herder, `dca->dcb`. The properties file must come before
  `--clusters`, which takes several values and would swallow it.
- **A positive reading of the marker, or no mirror.** A mirror starts only when the marker names a known DC that is
  not the pod's own. An empty, unreadable or unknown marker starts nothing and stops a running mirror (it used to
  differ from the DC name and start one).
- **Three brokers in both clusters before a launch.** MirrorMaker 2 creates its offset-syncs, checkpoints and
  heartbeats topics once, at start, with replication factor 3, and does not retry. A mirror launched while one
  cluster had a single registered broker ran for good without its offset-syncs topic and copied 18 of 1314 records.
- **Exactly-once source support** (`exactly.once.source.support`, `dedicated.mode.enable.internal.rest`, a
  `read_committed` source consumer): the copied records and the source offsets are committed in one transaction on
  the target, so a restart resumes after the last copied record. See "What was measured" for what it removes and
  what it costs.

## Unplanned DC loss

1. The failover controller moves the Lease to `dc-b` and writes `dc-b` into the marker of `dc-b`. `mm2-1` sees that
   its own DC is now active and stops mirroring.
2. Producers and consumers use the `dc-b` bootstrap servers. There is no promotion: cluster B was always writable,
   and its mirrored topics are ordinary topics.
3. Consumer groups resume from the offsets MM2 synced (`sync.group.offsets`), so they re-read a little (duplicates)
   rather than skipping.

## Planned switchover

Stop producers on the active cluster, wait until the mirror has copied everything (count the records of both
clusters: with exactly-once mirroring the end offsets of the target run ahead of the source's by one commit marker
per transaction and partition, so they no longer count records), then:

1. Delete the offsets topic of the **reverse** flow while no mirror runs (`mm2-offsets.dca.internal` on B when
   returning to `dc-a`). MM2 keeps its source offsets there. Its copy is the position A had when the old mirror last
   ran; the data of the rebuilt A now differs, so the new mirror would resume from an old position and copy the
   tail again. Without the topic the new mirror starts at `latest`. Measured: the same run with the deletion removed
   ended with **1508 duplicated records on B** (the 1500 of `p2` and 8 more, copied a second time; none lost), failing the
   duplicate check, with exactly-once mirroring on. Exactly-once cannot help: re-copying from a stale position is a
   correct copy of what the source holds. Resetting offsets through the Connect REST API (KIP-875) would avoid the
   delete, but in 3.9.1 the dedicated-mode REST server registers only `InternalMirrorResource`, so this stays a delete of one topic.
2. Flip the marker of the DC that STOPS mirroring first (`dc-a`, whose `mm2-0` mirrors B into A), and wait until that
   mirror is gone. Both directions alive at once is a loop under `IdentityReplicationPolicy`.
3. Flip the marker of the DC that starts mirroring (`dc-b`), and wait until the new mirror reads.
4. Let producers resume only when a **canary round** has reached the passive cluster on every partition: keyed
   records written to the active cluster until one whole round (36 records, every partition) is on the other side.
   With `latest`, a record written before a task reads its partition is never copied, and the tasks of a restarted
   mirror start in more than one step. Canaries written before the tasks read are lost on purpose; the proving
   round is the evidence.

Zero records are lost because nothing is produced between the drain and the proof that the mirror reads. The earlier
gates were a fixed 70 s wait, then the advance of the mirrored heartbeat topic (`dca.heartbeats` on B). The heartbeat
topic advanced only because of the reverse herder that `--clusters` removed, and said nothing about the partitions
of `orders`; the fixed wait did not know when the markers reached the pods.

## Failback

A returning cluster holds records the survivors never received (the stranded tail) and topics that diverged
afterwards. Do not mirror into it. `mm2-0` stays idle while its marker says its DC is active, which is what a stale
marker says. Decide what to do with the tail (extract it, or accept the loss), delete the stale topics, then flip the
marker of the returning DC to the new active one, with the `backfill` key set (an empty cluster must be copied from the beginning): `mm2-0` mirrors the active cluster back into it. Remove `backfill` when the copy is done, so a later restart resumes instead of replaying. When it has
caught up, do a planned switchover to move the active role home.

## What was measured

All figures are from the real two-cluster kind runs described under "Verified", a producer at 50 records a second
with `acks=all`, and from five consecutive runs of `hack/e2e-arch.sh kafka` on the final manifests (all five passed all
25 checks, in 20 to 23 minutes each). RTO excludes failure detection, which the played controller does at once; a real
controller adds its Lease timeout. The marker reaches a pod through a ManifestWork and the kubelet's ConfigMap sync,
which is part of the failback figures. Run by run, in the order 1 to 5:

- Power off `dc-a` (three brokers and `mm2-0`): the first acknowledged write on cluster B, after the played client
  re-point, 2.7 s after the kill in every run. There is no promotion step.
- Loss: `p1` (`acks=all`, 50 a second) had 5423, 5423, 5401, 5407 and 5403 acknowledged records on A; **0, 1, 0, 3 and 2**
  were absent on B (the mirror lag measured just before the kill was 0 every time, and the check allows that lag
  plus 100). Not forced: a larger un-mirrored tail.
- Consumer group `g1` resumed on B from the offsets MM2 had synced: it re-read 229, 187, 134, 141 and 203 records it had
  already consumed (at-least-once) and missed none.
- Return of `dc-a`: its brokers came back with their data; `mm2-0` stayed idle (stale marker). A held 0, 1, 0, 3 and 2
  records B lacked, none of which reached B, and the canary written to the stale A did not either.
- Rebuild of A as a mirror of B (delete the stale topic, marker with `backfill`): A and B identical, 6923, 6922,
  6901, 6904 and 6901 records, within 5 polls.
- Failback by planned switchover: producers stopped, the reverse offsets topic deleted, the marker of `dc-a` flipped
  (`mm2-0` stopped), then the marker of `dc-b` (`mm2-1` launched). `mm2-1` was launched 82.0, 111.4, 20.4, 54.7 and 52.9 s
  after the drain (marker delivery to the pod dominates, which is why a fixed wait cannot be right). The canary gate
  passed after 139.6, 130.8, 78.2, 112.7 and 116.4 s; the first acknowledged write on A came 162.1, 147.3, 106.3, 141.2 and
  139.0 s after the drain. **In four of the five runs the first canary round, written right after the launch, was lost
  entirely (36 of 36 records)**: the tasks of a fresh mirror had not read their partitions yet. These are the records
  a producer would have lost at the old fixed wait; with the gate the producers write only after a whole round
  has arrived. The mirror then caught up 27.6, 27.8, 15.6, 21.6 and 21.5 s after `p3` (3000 records) finished.
- Final: A and B hold the same records in every run (9923, 9922, 9901, 9904 and 9901), **0 duplicates on either side in
  all five runs, 0 on one side but not the other**, every record `p3` was told was acknowledged on both.

**What the two MirrorMaker 2 changes were measured to do** (experiments on the kind test bed, same images):

- The loop is deterministic with the old launch. Heartbeats are on, so `mm2-0` built a `dca->dcb` herder against
  cluster B, joined group `dca-mm2` and, as the only member, started the stored `enabled: true` tasks of the flow
  `mm2-1` had left there, then rewrote the config to `enabled: false` 12 s later. With the rewrite made to fail
  (the config topic refusing the write, `max.message.bytes=10`, the leader logs `Failed to configure ... connector`
  once and never retries) the rogue `dca->dcb` tasks and the real `dcb->dca` tasks ran together: **7910 and 10600
  records became 462193 and 603670 within a minute of the launch and 6.8 million before the marker stopped `mm2-0`**.
- The loss is deterministic too. After a rebuild the stored config on B said `enabled: false` (written by `mm2-0`'s
  herder). With the write at the planned switchover made to fail, `mm2-1` launched, was the leader, failed to write
  `enabled: true`, and never retried: 50 canaries written to A over 3.5 minutes, **0 reached B**, and removing the fault
  did not restart the mirror. Natural runs reach the same state when `mm2-1` is not the leader at the right moment
  (one run: the mirror caught up 564 s after the first write on A, and 258 records were lost).
- With `--clusters`, `mm2-1` logs `Targeting clusters [dcb]`, `creating herder for dca->dcb` and `starting with 1 herders`.
  Every run asserts it.
- Exactly-once mirroring, forced restarts of the mirror process on a topic written at 50 a second, 9000 records:
  graceful restarts (three SIGTERM) after a warm-up gave exact copies with and without it; **three SIGKILLs gave 20092
  records on B (4712 values present more than once) without it and exactly 9000, 0 duplicates, 0 missing with it.**
  Restarts within 20 s of the first record of a new topic, before any offset was committed, lost records either way
  (148 without exactly-once, 331 with it: the restarted tasks begin at `latest`).

## Limits

- **An unplanned loss loses the un-mirrored tail.** MM2 has no synchronous mode. The size of the tail is the mirror
  lag at the failure; monitor it and decide what lag you can accept. With exactly-once mirroring do not read the lag
  from end offsets: the target's end offsets run ahead of the source's by one transaction commit marker per
  transaction and partition (a run showed B 13 offsets ahead in each partition after three minutes with identical
  data), so the difference is negative. Count records with a `read_committed` consumer, as the test does, or use the
  MirrorSourceConnector metrics (`replication-latency-ms`, `record-age-ms`; named in the Kafka documentation, not
  exercised here).
- **Consumers see duplicates after the move**, because offset sync is periodic. Consumers must be idempotent.
- **A stale marker does not fence a partition.** If the old active DC is still alive but cut off, producers
  pointed at it keep writing to the wrong cluster. Fencing is the failover controller's Lease check, not this design.
- **A planned switchover must wait for the mirror to READ.** With `offset.reset = latest`, a record written to the new
  active cluster before the tasks of `mm2` on the passive side read their partitions is never copied. A run with a
  slow `mm2-1` lost 258 of the 3000 records produced right after the markers were flipped, and in four of five later
  runs the first 36-record canary round written right after the launch was lost the same way. The gate is a canary
  round that reaches the passive cluster on every partition; neither a fixed wait nor the mirrored heartbeat topic
  proves that. The heartbeat gate was removed because that topic advanced only through the reverse herder.
- **Mirroring is exactly-once only when the offsets exist.** The records and the source offsets are committed in one
  transaction, so a SIGKILL of a warmed-up mirror copied nothing twice. A restart before the first commit starts at
  `latest` and loses what was written meanwhile, with or without exactly-once.
- **Exactly-once costs the offset arithmetic.** Commit markers occupy offsets on the target (see the first limit), the
  mirror needs the internal REST server (port 8083 of the `mm2` pod) and a source consumer that reads only committed
  records, and the tasks start a little later than plain ones. A consumer that is fed continuously never goes idle,
  so a record count must be capped.
- **A mirror must not launch before both clusters have three brokers.** MM2 creates some topics once, without a retry
  (see "How `mm2-entry.sh` launches MirrorMaker 2"). The pod waits up to 40 attempts, then launches anyway.
- Mirror direction reversal with `IdentityReplicationPolicy` can loop. The marker allows exactly one mirror and
  `--clusters` leaves one herder per pod; the planned switchover resets the reverse offsets topic and stops the old
  mirror before it starts the new one. Do not run both directions.
- Transactions of YOUR applications do not survive the move: transactional state and producer ids are per cluster
  (the exactly-once above concerns only the mirror's own copy).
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

**Defects the real runs found, all fixed in the manifests and the pod script:**

1. With `consumer.auto.offset.reset = latest` a rebuilt (empty) cluster stayed empty: the source held 3111 records and
   0 were copied. The marker ConfigMap now carries an optional `backfill` key, read at each mirror launch, that
   selects `earliest` for the one-off rebuild.
2. With `earliest` as the default, the planned switchover replayed the whole topic into the other cluster (1500
   duplicates). The planned switchover must delete the stale offsets topic of the **reverse** flow
   (`mm2-offsets.dca.internal` on B), not `mm2-offsets.dcb.internal` as first written, and the default is `latest`.
3. A mirror loop (170331 records from about 3200) and a mirror that stayed off for 564 s (258 records lost) came from
   the launch with no `--clusters`: each `mm2` pod also ran the reverse herder and shared the other DC's Connect
   group and stored connector config. Reproduced on demand (see "What was measured"); fixed by `--clusters <own DC alias>`.
4. An empty marker started a mirror (an empty read differs from the DC name). Fixed in `mm2-entry.sh`; proven by
   `hack/dcdr/k8s/mm2-entry-selftest.sh`, which fails 11 of its 12 checks against the old script and passes all 12 against the new one.
5. A mirror launched while a cluster had one registered broker never created its offset-syncs topic and copied 18 of
   1314 records. Fixed by waiting for three brokers in both clusters before a launch.
6. A duplicated record after a restart (one run of five) and tripled data after a SIGKILL. Fixed by exactly-once
   source support, which makes the end offsets of a mirrored cluster unusable as a record count (the case now counts
   records).

**Not verified:** a non-zero un-mirrored tail; consumers with transactions; a partition; MM2 at larger volumes; more than
one topic; ACLs and TLS; Strimzi or the Kafka operator.
