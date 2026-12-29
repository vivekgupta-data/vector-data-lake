# Orchestration — Apache Airflow (Phase 1)

Will hold:
- `dags/dag_factory.py` — Metadata-driven dynamic multi-tenant DAG generator
- `dags/lake_maintenance_dag.py` — Delta table compaction & drift checks
- `plugins/vdl_airflow/` — Cloud-agnostic `VDLComputeOperator` & deferrable sensors
