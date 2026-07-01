# Deploying goAML ETL on OpenShift Local (CRC)

This directory contains a Kustomize base that deploys the same 8-service
pipeline as `docker-compose.yml`, but on a single-node OpenShift cluster
(CodeReady Containers).

## Prerequisites

1. Install and start CRC. Give it enough headroom — MSSQL alone wants ~2 GiB.
   ```bash
   crc setup
   crc start --memory 12288 --cpus 6 --disk-size 60
   eval $(crc oc-env)
   oc login -u kubeadmin -p $(crc console --credentials -o json | jq -r .clusterConfig.adminCredentials.password)
   ```
2. Local Docker daemon (for building and pushing the three custom images).

## One-time cluster setup

```bash
# 1. Create the namespace (also created by Kustomize; harmless if it exists).
oc new-project goaml-etl

# 2. MSSQL and Bitnami Spark expect to run as root or a fixed UID. Grant
#    the default ServiceAccount the anyuid SCC.
oc adm policy add-scc-to-user anyuid -z default -n goaml-etl

# 3. Log in to the internal image registry.
oc registry login --insecure=true
```

## Push the three custom images to the CRC internal registry

```bash
# From repo root.
REG=$(oc registry info)
NS=goaml-etl
TAG=v1

docker build -t $REG/$NS/airflow:$TAG  -f docker/airflow/Dockerfile  .
docker build -t $REG/$NS/spark:$TAG    -f docker/spark/Dockerfile    .
docker build -t $REG/$NS/mock-api:$TAG -f docker/mock-api/Dockerfile .

docker push $REG/$NS/airflow:$TAG
docker push $REG/$NS/spark:$TAG
docker push $REG/$NS/mock-api:$TAG
```

The manifests reference these images via the in-cluster registry hostname
`image-registry.openshift-image-registry.svc:5000/goaml-etl/<name>:v1`, so no
`imagePullSecrets` are needed once they are pushed.

## Fill in the secrets

```bash
cp deploy/openshift/base/secrets.env.example deploy/openshift/base/secrets.env
$EDITOR deploy/openshift/base/secrets.env    # SMTP creds, Fernet key, etc.
```

`secrets.env` is gitignored — never commit real credentials.

## Deploy

```bash
oc apply -k deploy/openshift/    # or: make openshift-up
```

Order of events:
1. Namespace + ConfigMaps + Secret + PVCs are created immediately.
2. Postgres StatefulSets and MSSQL come up.
3. `mssql-seed`, `seed-raw-csvs`, and `airflow-init` Jobs run once each.
4. `mock-api`, `spark-master`, `spark-worker`, `airflow-webserver`, and
   `airflow-scheduler` come up.

Watch pods:
```bash
oc get pods -n goaml-etl -w
```

## Access the UIs

```bash
oc get routes -n goaml-etl
# airflow      airflow-goaml-etl.apps-crc.testing        airflow-webserver
# spark-master spark-master-goaml-etl.apps-crc.testing   spark-master
```

Login for Airflow: `admin / admin` (from `secrets.env`).

## Trigger a DAG run

```bash
oc -n goaml-etl exec deploy/airflow-scheduler -- \
  airflow dags trigger goaml_poc_etl_dag
```

Or use the "Trigger DAG" button in the Airflow UI.

## Tear down

```bash
oc delete -k deploy/openshift/    # or: make openshift-down
```

PVCs are deleted along with everything else — re-deploying gives you a
completely fresh stack.

## Troubleshooting

- **Pod stuck `Pending` with a PVC event**: CRC's default storage class provisions
  RWO PVCs. Because CRC is single-node, one PVC can be mounted by multiple
  pods on the same node, but at pod-startup time only *one* pod may be attaching
  at once. Use `oc rollout restart deploy/<name>` sequentially if needed.
- **`airflow-init` Job fails on the first `airflow db migrate`**: usually means
  the Postgres pod hasn't accepted connections yet. `oc delete job airflow-init`
  and reapply — the init-container will wait longer.
- **MSSQL pod CrashLoopBackOff**: check `oc logs sts/mssql` for password
  complexity errors. The SA password must have upper/lower/digit/symbol and be
  at least 8 characters.
