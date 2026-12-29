# 2. MySQL: Group Replication in each DC, one asynchronous channel between them

A Group Replication group of three in each cluster (intra-DC consensus, automatic primary election inside the DC),
and a native asynchronous replication channel from the active group to the passive one. The groups never span the
WAN: a Paxos round over a WAN taxes every commit and a partition would stall the group.

```mermaid
flowchart LR
  app([application tier<br/>CattleSet]) --> m{{"active DC marker<br/>(Lease, dr-controlplane)"}}
  m -->|writes| A1
  subgraph A["dc-a (Member), active, offline_mode OFF"]
    A1[("mysql-0<br/>PRIMARY")] --- A2[("mysql-1")] --- A3[("mysql-2")]
  end
  subgraph B["dc-b (Member), passive, offline_mode ON"]
    B1[("mysql-3<br/>PRIMARY of gr-b<br/>runs channel dr")] --- B2[("mysql-4")] --- B3[("mysql-5")]
  end
  A1 == "async channel 'dr' (GTID auto-position,<br/>connection failover over the members of gr-a)" ==> B1
  subgraph W["dc-w (Arbiter): no pod"]
    E["third etcd vote of the failover controller"]
  end
  E -. Lease .-> A
  E -. Lease .-> B
```

## When to use it

- The engine is MySQL 8.4 with Group Replication, and you want a primary election **inside** each DC that needs no
  controller (a pod or a node dying is handled by the group in tens of seconds, the DC stays up).
- The DC-to-DC step is asynchronous, so an unplanned DC loss can lose the unreplicated tail, and a planned
  switchover loses nothing.
- If you want one group across both DCs instead, you need three data-bearing locations and a low-latency link;
  that is the MongoDB design ([04](04-mongodb.md)), not this one.

The application tier is a CattleSet (see `kubeops.dev/cattleset` `design/`); its FailoverGroup `dependsOn` `mysql`.

## What PetSet does, and what it does not

| Concern | Who does it |
|---|---|
| Six pods, three per DC, stable names and claims | PetSet + PlacementPolicy |
| Recreate a pod of the surviving DC while the other is down | PetSet, **with `Parallel` only** (webhook warns otherwise) |
| Form and rejoin the in-DC group, reboot it after a complete outage | database operator or agent. Here: `agent()` in `mysql-entry.sh` (played) |
| Elect a primary inside a DC | **MySQL itself** (Group Replication), no controller |
| Define the cross-DC channel, start it on the group primary, move it when the primary changes | MySQL (asynchronous connection failover and the group member action `mysql_start_failover_channels_if_primary`); the channel is *defined* by the agent (played) |
| Say which DC is active | failover controller (dr-controlplane) |
| Fence a DC: refuse application connections | operator or agent: `offline_mode=ON`. Persisted, and set from the marker at start. |
| Re-clone a returning DC that holds errant transactions | operator or agent, with the MySQL CLONE plugin (played) |
| Namespace, Services, ConfigMaps, Secret on each Member | ManifestWork, written by you |
| Cross-cluster pod network and DNS | slice or mesh. Not PetSet. |

Needs open PR 69 (`initialActiveDC`) and open PR 66 (`slice` optional).

### Manifests

<!-- manifest: 02-mysql/00-placement.yaml -->
```yaml
# Hub cluster. Two Group Replication groups of three: pods 0-2 form group "gr-a" in dc-a,
# pods 3-5 form group "gr-b" in dc-b. dc-w is the third vote for the failover controller
# (Arbiter: no pod). The groups never span the WAN; an asynchronous channel joins them.
apiVersion: apps.k8s.appscode.com/v1
kind: PlacementPolicy
metadata:
  name: mysql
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
        name: mysql
---
apiVersion: apps.k8s.appscode.com/v1
kind: FailoverGroup
metadata:
  name: mysql
```

<!-- manifest: 02-mysql/20-petset.yaml -->
```yaml
# Hub cluster.
apiVersion: apps.k8s.appscode.com/v1
kind: PetSet
metadata:
  name: mysql
  namespace: demo
spec:
  distributed: true
  replicas: 6
  serviceName: mysql-pods
  podManagementPolicy: Parallel
  podPlacementPolicy:
    name: mysql
  selector:
    matchLabels:
      app: mysql
  template:
    metadata:
      labels:
        app: mysql
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: mysql
          image: mysql:8.4
          command: ["bash", "/scripts/mysql-entry.sh"]
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: MYSQL_ROOT_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: mysql-auth
                  key: MYSQL_ROOT_PASSWORD
            - name: MYSQL_ROOT_HOST
              valueFrom:
                secretKeyRef:
                  name: mysql-auth
                  key: MYSQL_ROOT_HOST
          ports:
            - name: mysql
              containerPort: 3306
            - name: gr
              containerPort: 33061
          readinessProbe:
            exec:
              command: ["bash", "-c", "mysql -uroot -p\"$MYSQL_ROOT_PASSWORD\" -h127.0.0.1 -Nse \"select member_state from performance_schema.replication_group_members where member_id=@@server_uuid\" 2>/dev/null | grep -q ONLINE"]
            periodSeconds: 5
          volumeMounts:
            - name: data
              mountPath: /var/lib/mysql
            - name: scripts
              mountPath: /scripts
            - name: conf
              mountPath: /etc/mysql-dcdr
            - name: active
              mountPath: /etc/mysql-active
      volumes:
        - name: scripts
          configMap:
            name: mysql-scripts
            defaultMode: 0755
        - name: conf
          configMap:
            name: mysql-conf
        - name: active
          configMap:
            name: mysql-active
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 2Gi
```

Supporting objects, per Member: [10-support.yaml](manifests/02-mysql/10-support.yaml) (Services, Secret, topology,
`mysql-entry.sh`) and [15-active-dc.yaml](manifests/02-mysql/15-active-dc.yaml).

## Unplanned DC loss

1. The failover controller moves the Lease to `dc-b` (it has `dc-b` and the third vote).
2. The agent stops and resets channel `dr` on every `gr-b` member and sets `offline_mode=OFF` on them; the `gr-b`
   primary was already writable inside the group. The application tier follows the Lease.

## Planned switchover

Fence the active group (`offline_mode=ON` on all members, which disconnects applications), wait until the passive
group has executed the active group's `gtid_executed` (`WAIT_FOR_EXECUTED_GTID_SET`), stop the channel on the passive
group and open it, then define the channel the other way on the old active group. Zero transactions are lost
because nothing was accepted after the fence.

## Failback

A returning DC restarts every member from its own disk, with a **complete outage** of its group: the agent waits for
a majority of the DC, then all members run the same choice (most transactions, lowest ordinal on a tie) and exactly
one bootstraps; the rest rejoin by distributed recovery. The returning group may hold transactions the promoted
group never received (errant). Check `GTID_SUBTRACT(gr_a_executed, gr_b_executed)`: if it is not empty the group must
not become a replica of `gr-b`; clone every member from `gr-b` (CLONE), regroup, then define the channel
`gr-a <- gr-b`. Then do a planned switchover.

## What was measured

Docker rehearsal, writer at 50 inserts a second. Not Kubernetes figures; RTO excludes failure detection.

@@RESULTS@@
## Limits

- **A stale marker opens the returning DC.** The rehearsal reproduced it: `dc-a` came back with its old marker, so
  `offline_mode` was OFF and it took 100 writes the promoted DC never saw. The CLONE step discarded them, but they
  were acknowledged. A real fence is the Lease expiry check by the failover controller's agent (not run here).
- A complete outage of a group needs `agent()` (or an operator). MySQL does not reboot a group by itself. A first
  version of the script let every member bootstrap its own group; the rehearsal caught it, the script now waits for a
  majority and uses one deterministic choice. The choice is only as good as the view each member has; MySQL Shell's
  `rebootClusterFromCompleteOutage` is the production tool for it.
- The channel with connection failover has three requirements the rehearsal found: the replication user needs
  `SELECT` on `performance_schema` (without it the receiver hangs in "Checking source version" and retrieves
  nothing); the secondaries of the passive group must get the **plain** channel first (the failover flag is refused
  on a secondary); and then the primary sets the flag, which the group propagates. Doing it in any other order
  expels the secondaries from the group.
- Two clusters and two votes cannot fail over automatically; see the README on the third vote.
- Pod readiness in PetSet is the last ManifestWork feedback; a lost Member keeps its last "Ready".
- Memory: `mysqld` with `performance_schema` and Group Replication used 600 to 700 MB each in the rehearsal even with a 64 MB buffer pool.
- No TLS between groups, lab passwords, `MYSQL_ROOT_HOST=%`. Not a hardening guide.

## Verified, and not verified

@@VERIFIED@@
