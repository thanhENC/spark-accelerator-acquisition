variable "scale_factor" {
  description = "TPC-H scale factor: 1 is a quick check (~30 min with runs = 2), 10 is the published run (~2.5 h on 8 CPUs)."
  type        = number
  default     = 10
}

variable "runs" {
  description = "Timed runs per query; the median counts."
  type        = number
  default     = 5
}

variable "warmup" {
  description = "Runs per query before the timed ones; recorded, not counted."
  type        = number
  default     = 1
}

variable "results_dir" {
  description = "Where your results go, relative to the repo. results/ holds the published ones."
  type        = string
  default     = "my-results"
}

variable "engines" {
  description = "Spark runs to time (see bench/run.sh). Credential and grant checks always cover all of them."
  type        = list(string)
  default     = ["spark-vended", "spark-vended-ansioff", "comet-vended-bridge", "gluten-vended-sparkwrite", "gluten-static-ansioff"]
}

variable "include_sail" {
  description = "Also check and time LakeSail's Sail (Spark Connect)."
  type        = bool
  default     = true
}

variable "bench_cpus" {
  description = "CPUs for the engine container (Spark runs local[bench_cpus])."
  type        = number
  default     = 8
}

variable "bench_memory" {
  description = "Memory limit of the engine container, e.g. 12g."
  type        = string
  default     = "12g"
}

variable "build_images" {
  description = "Build the images here instead of pulling the published ones."
  type        = bool
  default     = false
}

variable "spark_image" {
  description = "Spark 4.1.2 with Iceberg, Comet, Gluten and the lab's credential bridge."
  type        = string
  default     = "docker.io/thanhenc/saa-spark:4.1.2-comet1.3.0-gluten1.8.0-connect"
}

variable "sail_image" {
  type    = string
  default = "docker.io/thanhenc/saa-sail:0.8.0"
}

variable "run_benchmark" {
  description = "false: only bring the stack up (catalog, storage, identity), e.g. to explore it."
  type        = bool
  default     = true
}

variable "run_id" {
  description = "Change it to run the benchmark again with the same settings."
  type        = string
  default     = "1"
}

variable "project_name" {
  description = "Docker Compose project name: containers and volumes are named <project>-*."
  type        = string
  default     = "saa"
}
