"""Static DAG contract tests; no EC2, Hadoop or Airflow database required."""

from pathlib import Path
import os
import subprocess
import unittest
from unittest.mock import patch

from airflow.exceptions import AirflowException

from airflow.models import DagBag


DAG_FOLDER = Path(__file__).resolve().parents[1] / "dags"


class CitationNetworkDagContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dag_bag = DagBag(dag_folder=str(DAG_FOLDER))
        cls.dag = cls.dag_bag.dags.get("citation_network_pipeline")

    def test_dag_imports_without_errors(self):
        self.assertEqual(self.dag_bag.import_errors, {})
        self.assertIsNotNone(self.dag)

    def test_dag_is_manual_and_single_run(self):
        self.assertIsNone(self.dag.schedule)
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        self.assertEqual(self.dag.max_active_tasks, 1)

    def test_expected_stages_exist(self):
        expected = {
            "project_config_check",
            "input_check",
            "ingestion_cleaning",
            "graph_construction_validation",
            "graph_analytics_config_check",
            "graph_analytics",
            "evolution_config_check",
            "evolution_data_generation",
            "dashboard_config_check",
            "dashboard_data_check",
        }
        self.assertEqual(set(self.dag.task_ids), expected)

    def test_pipeline_dependencies_are_sequential(self):
        chain = [
            "project_config_check",
            "input_check",
            "ingestion_cleaning",
            "graph_construction_validation",
            "graph_analytics_config_check",
            "graph_analytics",
            "evolution_config_check",
            "evolution_data_generation",
            "dashboard_config_check",
            "dashboard_data_check",
        ]
        for upstream_id, downstream_id in zip(chain, chain[1:]):
            downstream = self.dag.get_task(downstream_id)
            self.assertEqual(downstream.upstream_task_ids, {upstream_id})


    def test_remote_shell_commands_have_valid_bash_syntax(self):
        manifest_expression = "{{ ti.xcom_pull(task_ids='ingestion_cleaning') }}"
        for task_id in (
            "input_check",
            "ingestion_cleaning",
            "graph_construction_validation",
        ):
            with self.subTest(task_id=task_id):
                command = self.dag.get_task(task_id).command
                command = command.replace(manifest_expression, "/tmp/manifest.json")
                completed = subprocess.run(
                    ["bash", "-n"],
                    input=command,
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_ingestion_and_graph_templates_preserve_expected_tokens(self):
        ingestion_command = self.dag.get_task("ingestion_cleaning").command
        graph_command = self.dag.get_task("graph_construction_validation").command
        self.assertIn("printf '%s\\n'", ingestion_command)
        self.assertIn('names = {entry.get("filename")', ingestion_command)
        self.assertIn('if status not in {"SUCCESS", "PASS_WITH_WARNINGS"}:', graph_command)
        self.assertIn(
            "{{ ti.xcom_pull(task_ids='ingestion_cleaning') }}",
            graph_command,
        )

    def test_ssh_connection_requires_key_and_verifies_host_key(self):
        validator = self.dag.get_task("project_config_check").python_callable
        env = {
            "CNA_REMOTE_REPO_DIR": "/srv/citation-network-analytics",
            "CNA_RAW_INPUT_DIR": "/data/raw/dblp-ref",
            "CNA_LOCAL_STAGE_ROOT": "/var/tmp/citation-network-analytics",
            "CNA_HDFS_DATA_ROOT": "hdfs:///project/citation-network/v10/processed/v1",
            "CNA_HDFS_GRAPH_ROOT": "hdfs:///project/citation-network/v10/graph/v1",
            "CNA_DATA_CONTRACT_VERSION": "1.0.0",
            "AIRFLOW_CONN_CITATION_HADOOP_SSH": (
                "ssh://runner@ec2.example.test:22"
                "?key_file=%2Fhome%2Fairflow%2F.ssh%2Fid_ed25519"
                "&no_host_key_check=false&allow_host_key_change=false&look_for_keys=false"
            ),
        }
        with patch.dict(os.environ, env, clear=False):
            validator()

    def test_ssh_connection_rejects_disabled_host_key_verification(self):
        validator = self.dag.get_task("project_config_check").python_callable
        env = {
            "CNA_REMOTE_REPO_DIR": "/srv/citation-network-analytics",
            "CNA_RAW_INPUT_DIR": "/data/raw/dblp-ref",
            "CNA_LOCAL_STAGE_ROOT": "/var/tmp/citation-network-analytics",
            "CNA_HDFS_DATA_ROOT": "hdfs:///project/citation-network/v10/processed/v1",
            "CNA_HDFS_GRAPH_ROOT": "hdfs:///project/citation-network/v10/graph/v1",
            "CNA_DATA_CONTRACT_VERSION": "1.0.0",
            "AIRFLOW_CONN_CITATION_HADOOP_SSH": (
                "ssh://runner@ec2.example.test:22"
                "?key_file=%2Fhome%2Fairflow%2F.ssh%2Fid_ed25519"
                "&no_host_key_check=true&allow_host_key_change=false"
            ),
        }
        with patch.dict(os.environ, env, clear=False):
            with self.assertRaisesRegex(AirflowException, "host-key verification must remain enabled"):
                validator()

    def test_ssh_connection_rejects_host_key_changes(self):
        validator = self.dag.get_task("project_config_check").python_callable
        env = {
            "CNA_REMOTE_REPO_DIR": "/srv/citation-network-analytics",
            "CNA_RAW_INPUT_DIR": "/data/raw/dblp-ref",
            "CNA_LOCAL_STAGE_ROOT": "/var/tmp/citation-network-analytics",
            "CNA_HDFS_DATA_ROOT": "hdfs:///project/citation-network/v10/processed/v1",
            "CNA_HDFS_GRAPH_ROOT": "hdfs:///project/citation-network/v10/graph/v1",
            "CNA_DATA_CONTRACT_VERSION": "1.0.0",
            "AIRFLOW_CONN_CITATION_HADOOP_SSH": (
                "ssh://runner@ec2.example.test:22"
                "?key_file=%2Fhome%2Fairflow%2F.ssh%2Fid_ed25519"
                "&no_host_key_check=false&allow_host_key_change=true"
            ),
        }
        with patch.dict(os.environ, env, clear=False):
            with self.assertRaisesRegex(AirflowException, "host-key changes must be rejected"):
                validator()

    def test_heavy_jobs_do_not_auto_retry(self):
        for task_id in (
            "ingestion_cleaning",
            "graph_construction_validation",
            "graph_analytics",
            "evolution_data_generation",
        ):
            self.assertEqual(self.dag.get_task(task_id).retries, 0)


if __name__ == "__main__":
    unittest.main()
