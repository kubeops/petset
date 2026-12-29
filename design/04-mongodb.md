# 4. MongoDB: one replica set, five voters, three locations

One replica set of five voting members: two in each DC and one data-bearing **witness** in a third location.
Election, failover, failback and rollback are all `mongod`'s own; no controller promotes anything. This is
**group (quorum) replication**: a majority of voters decides.

```mermaid
flowchart LR
  app([application<br/>CattleSet]) -->|"replica set URI, w:majority"| P
  subgraph A["dc-a (Member), priority 2"]
    M0[("mongo-0")] --- M1[("mongo-1")]
  end
  subgraph B["dc-b (Member), priority 1"]
    M2[("mongo-2")] --- M3[("mongo-3")]
  end
  subgraph W["dc-w (Witness), priority 0"]
    M4[("mongo-4<br/>holds data, never primary")]
  end
  P{{"primary: one of the voters,<br/>elected by 3 of 5"}}
  M0 --- M2
  M0 --- M4
  M2 --- M4
```

## When to use it

- The engine is MongoDB and you have three locations that can all see each other, and the link between the two data
  DCs is good enough for `w:majority` writes (each one waits for a copy in another location).
- You want an automatic failover with no controller and no human, in seconds. This is the only one of the five
  designs where the database alone decides which DC is writable.
- With the third location holding data, either DC can be lost and the survivors (2 + 1 of 5) still elect a primary
  and still acknowledge `w:majority`. A third location with an **arbiter** would not do: it votes but holds no data,
  so after a DC loss `w:majority` (three data-bearing acknowledgments of five) could not be satisfied by the two
  remaining data members.
- If the third location is not available, use one of the asynchronous designs instead; two locations cannot do this.

The application tier is a CattleSet (see `kubeops.dev/cattleset` `design/`).

## What PetSet does, and what it does not

| Concern | Who does it |
|---|---|
| Five pods in three clusters (2 + 2 + 1), stable names, a claim each | PetSet + PlacementPolicy (role `Witness` for the third location) |
| Recreate a pod of a surviving location | PetSet, **with `Parallel` only** (webhook warns otherwise) |
| `rs.initiate` once, create the root user | pod 0 of the design's script (an operator in production) |
| Elect a primary, fail over, take it back by priority, roll back a returning primary's unreplicated writes | **MongoDB itself** |
| Planned switchover | a priority change (`rs.reconfig`), by a human or the failover controller. Played here. |
| Say which DC is active | not needed: the replica set's primary is the answer. The failover controller still serves the application tier. |
| Namespace, Service, Secret, ConfigMaps on each of the three locations | ManifestWork, written by you |
| Cross-cluster pod network and DNS | slice or mesh. Not PetSet. |

The one thing PetSet adds here that a single-cluster StatefulSet cannot do is put the fifth pod in a third cluster.

Needs open PR 69 (`initialActiveDC`) and open PR 66 (`slice` optional).

### Manifests

<!-- manifest: 04-mongodb/00-placement.yaml -->
```yaml
# Hub cluster. ONE replica set of five voting members stretched over three locations:
# two data members in dc-a, two in dc-b, one data-bearing Witness in dc-w (priority 0, so
# it never becomes primary). The Witness is the third vote: with it, either DC can be lost
# and the survivors (2 + 1 = 3 of 5) still elect a primary and still acknowledge
# w:majority writes. An Arbiter would NOT do (it votes but holds no data, so w:majority
# could not be acknowledged by the two remaining data members).
apiVersion: apps.k8s.appscode.com/v1
kind: PlacementPolicy
metadata:
  name: mongo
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
        role: Witness
        replicaIndices: [4]
    failoverPolicy:
      mode: TwoDC
      initialActiveDC: dc-a
      failoverGroupRef:
        name: mongo
---
apiVersion: apps.k8s.appscode.com/v1
kind: FailoverGroup
metadata:
  name: mongo
```

<!-- manifest: 04-mongodb/20-petset.yaml -->
```yaml
# Hub cluster.
apiVersion: apps.k8s.appscode.com/v1
kind: PetSet
metadata:
  name: mongo
  namespace: demo
spec:
  distributed: true
  replicas: 5
  serviceName: mongo-pods
  podManagementPolicy: Parallel
  podPlacementPolicy:
    name: mongo
  selector:
    matchLabels:
      app: mongo
  template:
    metadata:
      labels:
        app: mongo
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: mongod
          image: mongo:8.0
          command: ["bash", "/scripts/mongo-entry.sh"]
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
            - name: MONGO_ROOT_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: mongo-auth
                  key: MONGO_ROOT_PASSWORD
          ports:
            - name: mongo
              containerPort: 27017
          readinessProbe:
            exec:
              command: ["mongosh", "--quiet", "--eval", "db.hello().ok"]
            periodSeconds: 5
          volumeMounts:
            - name: data
              mountPath: /data/db
            - name: scripts
              mountPath: /scripts
            - name: conf
              mountPath: /etc/mongo-dcdr
            - name: key
              mountPath: /etc/mongo-key
      volumes:
        - name: scripts
          configMap:
            name: mongo-scripts
            defaultMode: 0755
        - name: conf
          configMap:
            name: mongo-conf
        - name: key
          secret:
            secretName: mongo-auth
            items:
              - key: keyfile
                path: keyfile
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        resources:
          requests:
            storage: 2Gi
```

Supporting objects, applied to **all three** locations: [10-support.yaml](manifests/04-mongodb/10-support.yaml)
(Service, Secret with the keyfile, topology and priorities, `mongo-entry.sh`). There is no active-DC marker file:
the replica set carries that fact itself.

## Unplanned DC loss

Nothing is done. The members of the lost DC stop answering, the other two data members and the witness elect a
primary after `electionTimeoutMillis` (set to 5 s). The driver's retryable writes find it. With `w:majority` no
acknowledged write is lost; with `w:1` the writes the old primary acknowledged but never replicated are rolled back
when it returns.

## Planned switchover

Raise the priority of the `dc-b` members above the `dc-a` members (`rs.reconfig`). MongoDB hands the primary over
by itself, after the new one has caught up, so no acknowledged write is lost.

## Failback

Start the lost DC's pods. They rejoin, catch up or roll back their un-replicated tail (to a `rollback` directory,
so nothing is silently destroyed), and since `dc-a` has the higher priority the primary moves back by itself once
it has caught up (priority takeover). No operator action.

## What was measured

All figures are from the real three-cluster kind runs described under "Verified", two writers at 50 inserts a
second: one `w:majority`, one `w:1`.

@@RESULTS@@

## Limits

- **`w:1` writes can be lost** in an unplanned failover (rolled back on return). Use `w:majority` for data you
  cannot lose.
- **The witness must hold data.** An arbiter breaks `w:majority` after a DC loss (see above).
- **Two of five voters cannot elect.** If the witness location is lost together with a DC, there is no primary and
  no writes; the run below shows it. The third location is a real availability dependency, not decoration.
- The link quality matters more here than in the asynchronous designs: every `w:majority` write waits for the WAN.
- Planned switchover by priority is graceful but not instantaneous for clients; they see a step-down and retry.
- Pod readiness in PetSet is the last ManifestWork feedback; a lost Member keeps its last "Ready".
- Not a hardening guide: a lab keyfile, no TLS.

## Verified, and not verified

@@VERIFIED@@
