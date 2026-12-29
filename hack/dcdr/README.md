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

## Kubernetes test bed (`setup.sh`, `deploy-petset.sh`, `slice-dns.sh`): NOT RUN TO COMPLETION

Three kind clusters (`petset-hub`, `petset-dc-a`, `petset-dc-b`), real OCM from `clusteradm`, the
petset controller built from this tree with its real webhooks, and two played stand-ins (static routes
between the node containers, one dnsmasq container for `*.svc.slice.local`).

On the machine this work was done on, `kind create cluster` failed at the first node: the kubelet logs
`error creating fsnotify watcher: too many open files`. `fs.inotify.max_user_instances` is 128 and
another tenant's kind cluster holds all but 3 of root's instances (the check is `rehearse/` free of any
setup; see the report). Raising the limit needs root, which this work was not allowed to use.
Everything after `kind create cluster` in `setup.sh` is therefore **untested**. If you have a host
with `sysctl fs.inotify.max_user_instances=1024` (or more), `setup.sh` is the place to start; expect to
fix it.
