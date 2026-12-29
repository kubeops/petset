# DC/DR reference architectures on PetSet

Five reference architectures for a database that must survive the loss of a whole data center, each running
as a PetSet that spans **two Kubernetes clusters** (two Members of an Open Cluster Management hub). They were
chosen to cover the four ways a database copies data between sites:

| # | Application | Replication model | Document |
|---|---|---|---|
| 1 | PostgreSQL 18 | single writer, asynchronous physical streaming | [01-postgresql.md](01-postgresql.md) |
| 2 | MySQL 8.4 | group replication inside each DC, asynchronous channel between them | [02-mysql.md](02-mysql.md) |
| 3 | Kafka 3.9 | two independent clusters, asynchronous mirroring (MirrorMaker 2) | [03-kafka.md](03-kafka.md) |
| 4 | MongoDB 8.0 | one replica set, quorum (majority) across three locations | [04-mongodb.md](04-mongodb.md) |
| 5 | Cassandra 5.0 | leaderless, per-request consistency, two data centers in one ring | [05-cassandra.md](05-cassandra.md) |

No substitution was needed: all five were run end to end on real clusters (see "How this was tested").

The application tier that talks to these databases is a CattleSet, designed in `kubeops.dev/cattleset` under
`design/`. The two layers fit together by a dependency: the CattleSet's FailoverGroup `dependsOn` the database's
FailoverGroup, so the application follows the database and never leads it. Data tier on PetSet, app tier on CattleSet.

## What PetSet is in all five

PetSet is the **workload layer**. In every design it does the same four things and nothing else:

1. It puts ordinal N in the cluster the PlacementPolicy names, with the stable name `<set>-N` and one claim
   per pod (one ManifestWork per pod and per claim).
2. It recreates a pod of a surviving cluster, **if `podManagementPolicy: Parallel`**. With the default
   `OrderedReady` the controller never creates ordinal N while a lower ordinal is not Ready; the low ordinals live in
   the dead DC, so the surviving DC cannot replace a pod. The webhook now warns about it
   (`TestSurvivingDCRecreatesAPodOnlyWithParallel` proves the controller side), and the manifest test requires
   `Parallel` in every design.
3. It refuses a spec where an ordinal has no cluster (webhook).
4. It reports status from ManifestWork feedback. That feedback **goes stale** when a Member is lost: the dead
   Member's pods keep their last "Ready" until the work agent reports again.

Everything else is the database's, an operator's or an agent's, or the failover controller's (dr-controlplane):

| Needs | PostgreSQL | MySQL | Kafka | MongoDB | Cassandra |
|---|---|---|---|---|---|
| Elect a leader inside a DC | operator (none in the design) | MySQL (Group Replication) | Kafka (KRaft) | MongoDB | none needed |
| Promote the other DC on a DC loss | operator or agent | operator or agent | none (already writable) | MongoDB (election) | none needed |
| Fence the old DC when it returns | operator or agent | operator or agent (`offline_mode`) | operator (idle mirror, rebuild) | MongoDB (rollback) | none needed |
| Say which DC is active for clients | failover controller | failover controller | failover controller | the replica set itself | not needed |
| Third vote | needed for automatic failover | needed | needed | **in the database**: a data-bearing witness | not needed by the database |

In the tests the operator and agent parts were **played** by the pod scripts in the manifests and by the test
scripts; each document says exactly which. KubeDB (the real operator) was not available.

## The third vote, honestly

Two clusters cannot fail over automatically. When `dc-a` goes silent, `dc-b` cannot tell a dead data center from a
cut link, and promoting the wrong one gives two writers. Something has to break the tie, and that something has
to live in a third failure domain. Concretely:

- PostgreSQL, MySQL and Kafka rely on the failover controller's Lease. Its etcd needs **three members in three
  locations**; the `Arbiter` role in the PlacementPolicy (`dc-w`) names the third. It holds no pod and no data. Without
  it the controller must wait for a human, and these designs do not fail over by themselves.
- MongoDB needs the third location for its own quorum, and it must hold **data** (role `Witness`, priority 0): an
  arbiter would let a primary be elected but could not acknowledge `w:majority`.
- Cassandra's availability does not depend on a third location at all (`LOCAL_QUORUM` per DC), which is the price of
  weaker consistency between the DCs, not a free lunch.

Nothing in PetSet or PlacementPolicy supplies the vote. The PlacementPolicy only records where it lives. In the
tests the third location was the hub cluster registered as Member `dc-w`, and the controller's decisions were played.

## Comparison

@@COMPARISON@@

## How this was tested

All five were deployed from the manifests in `manifests/` on three kind clusters (`petset-hub`, `petset-dc-a`,
`petset-dc-b`), with real OCM (`clusteradm`), the petset controller and webhooks built from this branch, and the
real database images. For each: data written continuously, a **whole Member cluster powered off**
(`docker kill` of its node container), recovery, failback, and a count of acknowledged writes against what
survived. The scripts are `hack/dcdr/k8s/NN-name.sh`; the test bed is `hack/dcdr/setup.sh`.

What was **played** in every test: the failover controller (marker writes, promotion, channel set up), and the
cross-cluster pod network and DNS (static routes between the kind node containers, one dnsmasq for
`*.svc.slice.local`; production uses KubeSlice, Submariner, Cilium ClusterMesh or a routed network). PetSet does not
provide either.

`hack/dcdr/rehearse/` holds an earlier rehearsal of the same pod scripts under plain Docker, written on a host
where three kind clusters would not start. It is **not** the test; its numbers are not used here.

The manifests are checked by `TestDesignManifests` and `TestDesignDocsEmbedTheManifests`
(`pkg/webhooks/apps/v1/design_manifests_test.go`): strict decoding, the PetSet through the real webhook defaulting and
validation, every mounted ConfigMap and Secret present, `Parallel`, and the documents embed the manifests verbatim.

## What these designs need from PetSet that upstream does not have

- A PlacementPolicy with `failoverPolicy` and `clusterSpreadConstraint` (already on master).
- `failoverPolicy.initialActiveDC` (open PR 69) and an optional `clusterSpreadConstraint.slice` and
  `FailoverGroupMember.handoffTo` (open PR 66). The branch for this work carries both.
- The webhook warning for OrderedReady with a failover policy (this branch).
