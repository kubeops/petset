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
