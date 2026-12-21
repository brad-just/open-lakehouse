output "connections" {
  description = "Pipeline name -> Airbyte connection id (Airflow resolves connections by name, ids are for debugging)."
  value       = { for k, c in airbyte_connection.this : k => c.connection_id }
}
