output "report" {
  value = var.run_benchmark ? "${abspath(path.root)}/${var.results_dir}/REPORT.md" : "benchmark not run (run_benchmark = false)"
}

output "next" {
  value = "Rerun: terraform apply -var run_id=2   Remove everything: terraform destroy"
}
