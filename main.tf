# One command on an Ubuntu machine with Docker:  terraform apply
#
# Everything runs in Docker on this machine. compose.yaml describes the stack; Terraform checks
# the machine, gets the images, starts the stack and runs the benchmark job.
# `terraform destroy` removes the containers and volumes; the results stay.
# It uses only Terraform's built-in terraform_data, so there are no providers to download.

terraform {
  required_version = ">= 1.4"
}

locals {
  root = abspath(path.root)
  env = {
    COMPOSE_PROJECT_NAME = var.project_name
    BENCH_CPUS           = tostring(var.bench_cpus)
    BENCH_MEMORY         = var.bench_memory
    SPARK_IMAGE          = var.spark_image
    SAIL_IMAGE           = var.sail_image
    RESULTS_DIR          = var.results_dir
  }
  # Any change to these files rebuilds the images (when build_images = true).
  image_sources = sha1(join("", [for f in sort(concat(
    tolist(fileset(local.root, "spark/**")), tolist(fileset(local.root, "sail/**"))
  )) : filesha1("${local.root}/${f}")]))
}

resource "terraform_data" "preflight" {
  triggers_replace = [var.bench_cpus, var.bench_memory, var.scale_factor]
  provisioner "local-exec" {
    working_dir = local.root
    environment = local.env
    command     = "scripts/preflight.sh ${var.bench_cpus} ${var.bench_memory} ${var.scale_factor}"
  }
}

resource "terraform_data" "images" {
  depends_on       = [terraform_data.preflight]
  triggers_replace = [var.build_images, var.spark_image, var.sail_image, var.build_images ? local.image_sources : ""]
  provisioner "local-exec" {
    working_dir = local.root
    environment = local.env
    command     = var.build_images ? "docker compose --profile bench build" : "docker compose --profile bench pull --quiet"
  }
}

resource "terraform_data" "stack" {
  depends_on       = [terraform_data.images]
  triggers_replace = [var.project_name, filesha1("${local.root}/compose.yaml")]
  input            = { root = local.root, env = local.env }

  provisioner "local-exec" {
    working_dir = local.root
    environment = local.env
    command     = "docker compose up -d --wait"
  }
  provisioner "local-exec" {
    when        = destroy
    working_dir = self.input.root
    environment = self.input.env
    command     = "docker compose --profile bench down --volumes --remove-orphans"
  }
}

resource "terraform_data" "benchmark" {
  count            = var.run_benchmark ? 1 : 0
  depends_on       = [terraform_data.stack]
  triggers_replace = [var.scale_factor, var.runs, var.warmup, var.results_dir, join(" ", var.engines), var.include_sail, var.run_id]
  provisioner "local-exec" {
    working_dir = local.root
    environment = merge(local.env, {
      SF     = tostring(var.scale_factor)
      RUNS   = tostring(var.runs)
      WARMUP = tostring(var.warmup)
      PERF   = join(" ", var.engines)
      SAIL   = tostring(var.include_sail)
      REPORT = "false"
    })
    command = "mkdir -p $RESULTS_DIR && scripts/benchmark.sh 2>&1 | tee $RESULTS_DIR/benchmark.log"
    # tee hides the job's exit code; pipefail makes a failed job fail the apply
    interpreter = ["/bin/bash", "-o", "pipefail", "-c"]
  }
}

# Its own step, so that a report problem never makes the benchmark run again.
resource "terraform_data" "report" {
  count            = var.run_benchmark ? 1 : 0
  triggers_replace = [terraform_data.benchmark[0].id, filesha1("${local.root}/bench/report.py")]
  provisioner "local-exec" {
    working_dir = local.root
    environment = local.env
    command     = "scripts/report.sh"
  }
}
