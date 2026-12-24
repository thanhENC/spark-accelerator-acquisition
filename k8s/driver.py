"""Prints the driver pod for one run (JSON, for kubectl apply). Client mode: the pod is the driver
and asks Kubernetes for the executors.

    docker compose config --format json | python3 k8s/driver.py <pod> <label> <bench.py args...>

The environment comes from the spark service in compose.yaml. Only the driver gets it: executors
get no storage keys, except in the static-key runs, where the key is part of the Spark settings.
"""

import json
import os
import sys

pod, label, *bench = sys.argv[1:]
spark = json.load(sys.stdin)["services"]["spark"]
E = os.environ
native = not label.startswith("spark-")
gluten = "/opt/gluten/*"

conf = {
    "spark.driver.host": "$(POD_IP)",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.driver.extraJavaOptions": "-Dlog4j.rootLogger=WARN",
    "spark.executor.instances": E["EXECUTORS"],
    "spark.executor.cores": E["EXECUTOR_CORES"],
    "spark.executor.memory": E["HEAP_NATIVE"] if native else E["HEAP_PLAIN"],
    "spark.executor.memoryOverhead": E["OVERHEAD"],
    "spark.executorEnv.AWS_REGION": spark["environment"]["AWS_REGION"],
    "spark.scheduler.minRegisteredResourcesRatio": "1.0",  # start timing with every executor there
    "spark.scheduler.maxRegisteredResourcesWaitingTime": "120s",
    "spark.kubernetes.container.image": spark["image"],
    "spark.kubernetes.container.image.pullPolicy": "IfNotPresent",
    "spark.kubernetes.driver.pod.name": pod,  # executors go away with the driver
    "spark.kubernetes.executor.podTemplateFile": "/k8s/executor.yaml",
    "spark.kubernetes.authenticate.serviceAccountName": "spark",
}
cmd = ["/opt/spark/bin/spark-submit", "--driver-memory", "1g"]
if label.startswith("gluten-"):
    cmd += ["--driver-class-path", gluten]
    conf["spark.executor.extraClassPath"] = gluten
for k, v in conf.items():
    cmd += ["--conf", f"{k}={v}"]
cmd += ["/bench/bench.py", *bench, "--label", label]
if native:
    cmd += ["--offheap", E["OFFHEAP"]]

env = {**spark["environment"], "BENCH_MASTER": "k8s://https://kubernetes.default.svc", "BENCH_USAGE": "off",
       "BENCH_CORES": str(int(E["EXECUTORS"]) * int(E["EXECUTOR_CORES"]))}
mounts = ["bench", "k8s", "data"]
print(json.dumps({
    "apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod, "namespace": "default"},
    "spec": {
        "serviceAccountName": "spark", "restartPolicy": "Never",
        "containers": [{
            "name": "driver", "image": spark["image"], "imagePullPolicy": "IfNotPresent",
            "command": cmd, "securityContext": {"runAsUser": 0},
            "env": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}}]
                   + [{"name": k, "value": str(v)} for k, v in env.items()],
            "resources": {"requests": {"cpu": "500m", "memory": "1536Mi"}, "limits": {"memory": "2Gi"}},
            "volumeMounts": [{"name": m, "mountPath": f"/{m}", "readOnly": True} for m in mounts],
        }],
        "volumes": [{"name": m, "hostPath": {"path": f"/lab/{m}"}} for m in mounts],
    },
}))
