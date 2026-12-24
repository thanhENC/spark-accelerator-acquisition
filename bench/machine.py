"""The machine and limits the engine container ran with, as JSON, for the report."""

import json
import os
import platform
import re
import subprocess


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


cpu = re.search(r"model name\s*:\s*(.+)", read("/proc/cpuinfo"))
mem = re.search(r"MemTotal:\s*(\d+)", read("/proc/meminfo"))
quota = (read("/sys/fs/cgroup/cpu.max").split() + ["", ""])[:2]
limit = read("/sys/fs/cgroup/memory.max").strip()
java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()
print(json.dumps({
    "cpu": cpu.group(1).strip() if cpu else platform.machine(),
    "machine_cpus": os.cpu_count(),
    "machine_memory_gb": round(int(mem.group(1)) / 2**20) if mem else None,
    "kernel": platform.release(),
    "container_cpus": int(quota[0]) / int(quota[1]) if quota[0].isdigit() else None,
    "container_memory_gb": round(int(limit) / 2**30, 1) if limit.isdigit() else None,
    "java": java[0] if java else None,
}))
