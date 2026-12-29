# 1. PostgreSQL: single writer, asynchronous streaming across two clusters

One primary in one cluster, hot standbys in both, one cross-cluster WAL stream. The standby cluster
is read-only; promotion is a database operation, not a PetSet one.

```mermaid
flowchart LR
  app([application tier<br/>CattleSet, see cattleset/design]) --> w{{"active DC marker<br/>(Lease, dr-controlplane)"}}
  w -->|writes| P0
  subgraph A["dc-a (Member), active"]
    P0[("pg-0<br/>primary")]
    P1[("pg-1<br/>standby")]
    P0 --> P1
  end
  subgraph B["dc-b (Member), passive"]
    P2[("pg-2<br/>standby, the one WAN stream")]
    P3[("pg-3<br/>standby, repointed to pg-2 by the agent")]
    P2 --> P3
  end
  P0 == "async WAL stream (one copy over the WAN)" ==> P2
  subgraph W["dc-w (Arbiter): no pod"]
    E["third etcd vote<br/>of the failover controller"]
  end
  E -. "primary-DC Lease" .-> A
  E -. "primary-DC Lease" .-> B
```

## When to use it

- The engine is PostgreSQL (or anything with one writer and a physical log stream).
- You accept a bounded loss of the last unreplicated transactions on an unplanned DC loss, and zero on a
  planned switchover. For zero loss on a DC loss you need synchronous replication across the WAN, which makes
  every commit wait for the other DC and stops writes when it is gone (not designed here).
- Two clusters carry the data; a third location carries one vote, so that the surviving cluster can be told it
  is now the active one without a human (see below).

The application tier that talks to this database is a CattleSet, designed in
`kubeops.dev/cattleset` under `design/` (`01-hot-standby.md` and its siblings). This document is its data
tier: the CattleSet FailoverGroup `dependsOn` the `pg` FailoverGroup below, so the application follows the
database and never leads it.

## What PetSet does, and what it does not

| Concern | Who does it |
|---|---|
| Put pods 0 and 1 in `dc-a` and 2 and 3 in `dc-b`, with a stable name and a claim each | PetSet + PlacementPolicy `clusterSpreadConstraint` (one ManifestWork per pod and per claim) |
| Recreate a pod of the surviving DC while the other DC is down | PetSet, **only with `podManagementPolicy: Parallel`** (see Limits; the webhook warns otherwise) |
| Refuse a spec that leaves an ordinal without a cluster | PetSet webhook (`validatePlacementPolicy`) |
| Say which DC is active: one Lease, moved with a majority of three votes | failover controller (dr-controlplane), **not PetSet** |
| Bootstrap exactly one primary, clone the standbys, repoint every standby after a promotion | database operator or agent. Here: `pg-entry.sh` (played) |
| Promote a standby, repoint the others | database operator or agent. Here: the test script (played) |
| Fence a returning old primary, rewind it | database operator or agent. Here: `pg-entry.sh` (played) |
| Deliver Namespace, headless Service, ConfigMaps, Secret to each Member | ManifestWork or ManifestWorkReplicaSet, written by you; PetSet delivers only pods and claims |
| Cross-cluster pod network and DNS (`pg-2.pg-pods.demo.svc.slice.local`) | KubeSlice, Submariner, Cilium ClusterMesh or a routed pod network. Not PetSet. |

`initialActiveDC: dc-a` (open PR 69) keeps the first bootstrap in one DC. `slice` omitted from the PlacementPolicy
needs open PR 66 (`slice` optional). Nothing else outside this tree is needed.

### Manifests

All of them are under [manifests/01-postgresql](manifests/01-postgresql). The two that define placement are
embedded; the rest carry the pod scripts and are checked by the same test.

<!-- manifest: 01-postgresql/00-placement.yaml -->
```yaml
# Hub cluster. Pods 0 and 1 run in dc-a, pods 2 and 3 in dc-b. dc-w is the third vote
# (Arbiter: it holds no pod; the dr-controlplane etcd member lives there).
apiVersion: apps.k8s.appscode.com/v1
kind: PlacementPolicy
metadata:
  name: pg
spec:
  clusterSpreadConstraint:
    distributionRules:
      - clusterName: dc-a
        role: Member
        replicaIndices: [0, 1]
      - clusterName: dc-b
        role: Member
        replicaIndices: [2, 3]
      - clusterName: dc-w
        role: Arbiter
    failoverPolicy:
      mode: TwoDC
      initialActiveDC: dc-a
      failoverGroupRef:
        name: pg
---
# Created by the failover controller in production; listed so failoverGroupRef resolves.
apiVersion: apps.k8s.appscode.com/v1
kind: FailoverGroup
metadata:
  name: pg
```

<!-- manifest: 01-postgresql/20-petset.yaml -->
```yaml
# Hub cluster.
apiVersion: apps.k8s.appscode.com/v1
kind: PetSet
metadata:
  name: pg
  namespace: demo
spec:
  distributed: true
  replicas: 4
  serviceName: pg-pods
  # Parallel: a surviving DC must be able to recreate its pods while the other DC is down.
  podManagementPolicy: Parallel
  podPlacementPolicy:
    name: pg
  selector:
    matchLabels:
      app: pg
  template:
    metadata:
      labels:
        app: pg
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: postgres
          image: postgres:18
          command: ["bash", "/scripts/pg-entry.sh"]
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: pg-auth
                  key: POSTGRES_PASSWORD
          ports:
            - name: pg
              containerPort: 5432
          readinessProbe:
            exec:
              command: ["pg_isready", "-h", "127.0.0.1"]
            periodSeconds: 5
          volumeMounts:
            - name: data
              mountPath: /var/lib/postgresql/data
            - name: scripts
              mountPath: /scripts
            - name: conf
              mountPath: /etc/pg
            - name: active
              mountPath: /etc/pgactive
      volumes:
        - name: scripts
          configMap:
            name: pg-scripts
            defaultMode: 0755
        - name: conf
          configMap:
            name: pg-conf
            items:
              - key: topology
                path: topology
              - key: postgresql.dcdr.conf
                path: postgresql.dcdr.conf
        - name: active
          configMap:
            name: pg-active
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 1Gi
```

Supporting objects, applied to **each** Member (not by PetSet): [10-support.yaml](manifests/01-postgresql/10-support.yaml)
(Namespace, headless Service, Secret, topology and settings, `pg-entry.sh`) and
[15-active-dc.yaml](manifests/01-postgresql/15-active-dc.yaml) (the marker the failover controller writes).

## Unplanned DC loss

1. `dc-a` disappears. The failover controller loses the `dc-a` health Lease; with `dc-b` and the third vote
   it holds a majority of two, moves the primary-DC Lease to `dc-b`, and writes `dc-b` into the marker of the
   Member it can still reach.
2. The agent promotes `pg-2` (`pg_ctl promote`) and repoints the other standbys (`primary_conninfo`) to it. In the real run `pg-3` was **not** cascading from `pg-2`: it was cloned while `pg-2` was still cloning, so the script fell back to the primary. It lost its upstream with the primary and stayed silent until the agent repointed it.
3. The application tier follows the Lease (its FailoverGroup `dependsOn` this one).

PetSet does nothing in these steps. Its view of the dead Member is the last ManifestWork feedback, which goes
stale rather than failing (see Limits).

## Planned switchover

Update both markers to the target DC, stop the old primary cleanly (`pg_ctl stop -m fast`; the walsender ships
the shutdown checkpoint, so the standby has everything), promote the target. The old primary's pod restarts, finds a
primary elsewhere, rewinds and becomes a standby by itself.

## Failback

When `dc-a` is back its pods start from their own disks. `pg-entry.sh` looks for another primary before
starting writable: if `pg-2` answers as primary, `pg-0` runs `pg_rewind` against it and joins as a standby; if
no other primary is visible and the marker says its DC is not active, it **does not start** (fenced). Then do a
planned switchover to move the primary back.

## What was measured

All figures are from the real-cluster run described under "Verified", with a writer doing 50 inserts a second.
RTO figures exclude failure detection, which the played controller does at once; a real controller adds its Lease timeout.

- Power off `dc-a` (primary `pg-0` and `pg-1`): `pg-2` writable 1.7 s after the kill and the first acknowledged write
  on it 2.7 s after (the steps are the played controller's, so this is a floor, not a controller RTO).
- Loss: the writer had been told 974 inserts were committed; 0 were absent on the new primary. RPO 0 **in this run**:
  the replay lag on `pg-2` was 0 bytes before the kill (the stream on this link is never behind). Not forced: a run
  with a non-zero tail.
- Return of `dc-a` with a stale marker: `pg-0` became a standby of `pg-2` 88.6 s after the node was started. The
  rewind **failed** (`could not translate host name "pg-2..." to address`: the played DNS had not yet published the
  new primary's name) and the script fell back to a full `pg_basebackup`, which worked. `pg-1` stayed at 974 rows
  until the agent repointed it to `pg-2`, then caught up (6791 rows 20 s later).
- Failback by planned switchover (fast stop of `pg-2`, promote `pg-0`): writes refused for 0.8 s. The writer in `dc-b`
  had been told 6063 inserts were committed; 0 were absent on `pg-0`.
- Final: all four pods hold 10043 rows with the same md5 of the ids.
Not forced in this run: a non-zero unplanned loss. On a local Docker network the stream is never behind, so the
tail was empty. The size of the tail is the replication lag at the moment of the failure; bound it with
`wal_keep_size` and monitoring, not with this number.

## Limits

- **The marker is not a fence for a partition.** By reading `pg-entry.sh`: a returning primary whose marker is
  stale and which cannot see the new primary starts writable. This was **not** tested on Kubernetes. (An earlier
  Docker rehearsal on another host showed 100 acknowledged divergent writes, which are not figures of this work.)
  The real fence is a Lease expiry check by the failover controller's agent on the Member. That agent was not run.
- The standbys do not follow a promotion by themselves; something must repoint them. The run needed it for `pg-1`
  and `pg-3`.
- A returning primary's rewind needs the new primary's name to resolve. When it did not, the fallback was a full
  clone (88.6 s here, proportional to the database size otherwise).
- Two clusters and two votes cannot fail over automatically. The third vote (Arbiter `dc-w`: one etcd member, no
  pod) is what lets `dc-b` act when `dc-a` is silent; without it the controller cannot tell a dead DC from a
  cut link and must wait for a human. Nothing in PetSet or PlacementPolicy supplies the vote.
- `podManagementPolicy: Parallel` is required. Proven by `TestSurvivingDCRecreatesAPodOnlyWithParallel`: with
  OrderedReady the controller never creates ordinal 3 while ordinal 0 or 1 is not Ready, so the surviving DC
  cannot replace a pod during the outage. The PetSet webhook now warns about it.
- Pod readiness in PetSet is the last ManifestWork feedback. A lost Member's pods keep their last "Ready" until
  the work agent reports again, so `status.readyReplicas` overstates during an outage.
- No replication slots: `wal_keep_size = 2GB` bounds retention, so a standby that is down longer than 2 GB of WAL
  must be re-cloned (the script does that when `pg_rewind` fails, not when the standby is merely too far behind).
- Intra-DC failover (primary pod dies, `pg-1` should take over) is not designed or tested here: it needs the same
  agent logic with a local election.
- No TLS, no `pg_hba` restriction beyond a password, a lab Secret. Not a hardening guide.

## Verified, and not verified

Every number below is from a run on three real kind clusters (`petset-hub`, `petset-dc-a`, `petset-dc-b`) with real OCM,
the petset controller and webhooks built from this branch, and the design's own manifests, on 2026-12-30. Script:
`hack/dcdr/k8s/01-postgresql.sh`; test bed: `hack/dcdr/setup.sh`. "Power off a Member" means `docker kill` of its node container.

**Real:** kind, OCM (`clusteradm`, ManifestWork delivery), PetSet controller and webhooks, PlacementPolicy, the images
and pod scripts in the manifests, the loss of a whole Member cluster, its return from its own disks.

**Played** (a production site has real components; none is PetSet's job): the promotion, the repointing of standbys, the marker writes and the writer's re-pointing (all by the script); the cross-cluster pod network (static routes
between the node containers) and `*.svc.slice.local` DNS (one dnsmasq, synced from the pods of all three clusters), and
the failover controller's Lease, which was never run (its decisions are the script's steps).

**Not verified:** a non-zero unplanned loss; a network partition (the old primary alive but cut off; see Limits);
intra-DC failover (`pg-1` taking over from `pg-0`); `wal_keep_size` exhaustion; TLS; the failover controller itself;
the real PostgreSQL operator.
