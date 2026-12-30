# DC/DR test bed

Scripts behind `design/`. Two kinds, with very different status.

## Rehearsals (`rehearse/`): run, numbers are in the design documents

`rehearse/NN-name.sh` runs the design's own pod spec (image, command, env, ConfigMap and Secret files,
claim volumes, per-pod DNS names) under plain Docker with `pod2docker.py`, kills a whole data center
(`docker kill` of every container of one cluster), recovers, fails back, and counts acknowledged writes
against what survived. It reads `design/manifests/NN-name/` directly, so the scripts that run in the
rehearsal are the scripts in the manifests.

It is **not Kubernetes**: no kubelet, no Service, no probe loop, no OCM, no PetSet controller. It
proves the database-level procedures and the pod scripts; it does not prove placement, ManifestWork
delivery or controller behavior. The failover controller is played by the script, and each script says
which steps those are.

```
hack/dcdr/rehearse/01-postgresql.sh      # ... 05-cassandra.sh
```

Run one at a time (the scripts take no lock themselves; wrap them in `flock /tmp/heavy-job.lock`).
Output of the last runs: the "What was measured" section of each document.

## Kubernetes test bed (`setup.sh`, `k8s/`): the real test

Three kind clusters (`petset-hub`, `petset-dc-a`, `petset-dc-b`), real OCM from `clusteradm`, the petset controller
and webhooks built from this tree, and two played stand-ins (static routes between the node containers, one
dnsmasq container for `*.svc.slice.local`). `setup.sh` builds it (needs `fs.inotify.max_user_instances` of 512 or
more and room for three kind nodes plus the database pods; the hub cluster doubles as Member `dc-w`, the third location).

```
hack/dcdr/setup.sh                        # create; "setup.sh delete" removes it
hack/dcdr/k8s/01-postgresql.sh            # ... 05-cassandra.sh, one at a time, under flock /tmp/heavy-job.lock
hack/dcdr/k8s/run-all.sh [name ...]       # all five in sequence, logs in $HOME/petset-dcdr-state/NAME-final.log
```

Each script deploys the design's manifests, writes data with a client that records what it was told was
committed, powers off a whole Member (`docker kill` of its node container), recovers, fails back, and compares
acknowledged writes with what survived. `KEEP=1` keeps the deployment for inspection. The logs of the runs behind
the documents are in `results/`. `klib.sh` says which parts are played.

## The e2e entry point (`hack/e2e-arch.sh`, `.github/workflows/e2e-arch.yml`)

The same five tests with **assertions**, runnable as one command locally and as a manually triggered GitHub workflow.

```
hack/e2e-arch.sh postgresql|mysql|kafka|mongodb|cassandra|all
KEEP=1 hack/e2e-arch.sh kafka          # leave the clusters up for inspection
```

For each case it builds a fresh test bed (`setup.sh`, clusters `petset-e2e-hub`, `petset-e2e-dc-a`, `petset-e2e-dc-b`,
the petset controller built from the checkout), runs `k8s/NN-name.sh`, collects diagnostics on failure, and always
deletes the clusters. `all` runs the five one after another with a fresh bed each (measured on a 12 vCPU host with cached images: PostgreSQL 6.6,
MySQL 9.7, Kafka 17, MongoDB 8, Cassandra 16 minutes, about 58 minutes in all). Nothing outside the
`petset-e2e-*` clusters and the `petset-e2e-slice-dns` container is touched, and `DCDR_PREFIX` keeps the manual bed
(`petset-hub` and friends) apart.

The scripts in `k8s/` print what they measured (`result`, quoted by the design documents) and now also record
**checks** (`check`, `check_le`, `check_ok`, `expect_pods` in `k8s/klib.sh`); the process exits non-zero when any check
failed, or when none ran. What is asserted, per case:

- placement by ordinal: each Member runs exactly the pods its PlacementPolicy names, and no other pod of the namespace;
- replication working: the other data center holds what the primary acknowledged;
- loss of a whole data center (`docker kill` of its node): the survivors take over, the first write is acknowledged, and
  the acknowledged writes lost stay within what the document states (the un-replicated tail for the asynchronous
  designs, measured lag plus `TAIL_ALLOW`, default 100 writes, two seconds of the 50/s writers; none for MongoDB
  `w:majority` and Cassandra `EACH_QUORUM`; none on a planned switchover);
- no second writable primary at every checkpoint where the design claims one (PostgreSQL, MySQL, MongoDB), and for Kafka
  that a returning cluster with a stale marker does not mirror its stranded tail into the live one;
- failback, and identical data on every member at the end.

What is **played** is printed at the top of every case and repeated in the job summary: the failover controller, the
database operator or agent steps the document assigns to one, the cross-cluster pod network and DNS, the client, and the
third location (the hub cluster is `dc-w`). **Not asserted**, because the designs say they do not hold: a stale marker is
not a fence (MySQL accepts divergent writes on a returning DC until the Lease agent, which is not run here, fences it),
non-zero loss under a lagging link, and partitions.

Needs: docker, kind v0.33.0, kubectl, clusteradm v1.4.0 (`DCDR_TOOLS` or `PATH`), go, python3 with PyYAML, openssl,
`fs.inotify.max_user_instances` >= 512, `fs.inotify.max_user_watches` >= 65536, 12 GiB of memory and 15 GiB of free disk
(the script checks and says what is missing). The workflow pins kind, kubectl (sha256), clusteradm (sha256), the kind node
image (`setup.sh`), the OCM bundle (1.4.0) and the database images (the manifests); on a GitHub hosted `ubuntu-24.04`
runner (4 vCPU, 16 GiB) it frees disk space and raises the inotify limits first. A private repository's runner (2 vCPU,
8 GiB) is too small and the script refuses to start there.
