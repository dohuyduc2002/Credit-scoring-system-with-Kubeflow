"""DagBag import, structure and data-aware wiring under the real Airflow."""

from __future__ import annotations

import json
from datetime import timedelta

import pytest
from conftest import MANIFEST

DAG_IDS = {
    "dp1_landing_to_bronze",
    "dp2_bronze_to_gold",
    "dp3_training_snapshot",
    "model_monitoring",
    "openmetadata_ingestion",
    "rag_policy_ingestion",
}


def test_every_contract_dag_imports_without_errors(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dags) == DAG_IDS


def test_every_dag_is_bounded(dagbag):
    for dag in dagbag.dags.values():
        assert dag.max_active_runs == 1, dag.dag_id
        assert not dag.catchup, dag.dag_id
        for task in dag.tasks:
            assert task.execution_timeout <= timedelta(hours=1), task.task_id
            expected = 0 if task.task_id == "submit_retraining" else 2
            assert task.retries == expected, f"{dag.dag_id}.{task.task_id}"


def test_dp1_dp2_dp3_are_chained_through_assets(dagbag):
    from common import BRONZE, GOLD, TRAINING_SNAPSHOT

    dp1, dp2, dp3 = (
        dagbag.dags[i]
        for i in ("dp1_landing_to_bronze", "dp2_bronze_to_gold", "dp3_training_snapshot")
    )
    assert dp1.get_task("load_bronze").outlets == [BRONZE]
    assert dp2.timetable.asset_condition.objects == (BRONZE,)
    assert dp2.get_task("publish_metrics").outlets == []
    assert dp2.get_task("materialize_features").outlets == [GOLD]
    assert dp3.timetable.asset_condition.objects == (GOLD,)
    assert dp3.get_task("export_snapshot").outlets == [TRAINING_SNAPSHOT]


def test_cosmos_renders_one_run_and_test_task_per_dbt_model(dagbag):
    dag = dagbag.dags["dp2_bronze_to_gold"]
    nodes = json.loads(MANIFEST.read_text())["nodes"].values()
    models = {n["name"] for n in nodes if n["resource_type"] == "model"}
    assert {"applications", "fct_applications", "feat_applicant_credit"} <= models
    for model in models:
        assert f"dbt.{model}.run" in dag.task_ids
        run = dag.get_task(f"dbt.{model}.run")
        if f"dbt.{model}.test" in dag.task_ids:
            assert run.downstream_task_ids == {f"dbt.{model}.test"}
    assert "dbt.snp_applicant_snapshot" in dag.task_ids
    # dbt lineage survives the rendering, and metrics are published only after it.
    features = dag.get_task("dbt.feat_applicant_credit.run")
    assert "dbt.applications.test" in features.upstream_task_ids
    publish = dag.get_task("publish_metrics")
    assert "dbt.obt_application_risk.test" in publish.upstream_task_ids
    assert publish.downstream_task_ids == {"publish_serving"}
    assert dag.get_task("publish_serving").downstream_task_ids == {"apply_features"}
    assert dag.get_task("apply_features").downstream_task_ids == {"materialize_features"}
    assert dag.get_task("materialize_features").downstream_task_ids == set()


@pytest.mark.parametrize("running", [0, 1])
def test_load_and_transform_wait_for_each_other(dagbag, monkeypatch, running):
    """dp1 must not swap bronze partitions while dp2 reads them."""
    asked = []

    class TaskInstance:
        def get_dr_count(self, dag_id, states):
            asked.append((dag_id, None, states))
            return running

        def get_ti_count(self, dag_id, task_ids, states):
            asked.append((dag_id, task_ids, states))
            return running

    for dag_id, task_id in (
        ("dp1_landing_to_bronze", "wait_for_transform"),
        ("dp2_bronze_to_gold", "wait_for_load"),
    ):
        poke = dagbag.dags[dag_id].get_task(task_id).python_callable
        monkeypatch.setitem(poke.__globals__, "get_current_context", lambda: {"ti": TaskInstance()})
        assert poke() is (running == 0)

    assert asked == [
        ("dp2_bronze_to_gold", None, ["running"]),
        ("dp1_landing_to_bronze", ["load_bronze"], ["running", "up_for_retry"]),
    ]
    dp1 = dagbag.dags["dp1_landing_to_bronze"]
    dp2 = dagbag.dags["dp2_bronze_to_gold"]
    assert "wait_for_transform" in dp1.get_task("load_bronze").upstream_task_ids
    assert dp2.get_task("wait_for_load").upstream_task_ids == set()
    assert "wait_for_load" in dp2.get_task("dbt.applications.run").upstream_task_ids


def test_multi_model_tests_wait_for_all_parents(dagbag):
    dag = dagbag.dags["dp2_bronze_to_gold"]
    task = dag.get_task("dbt.assert_features_ignore_future_history_test")
    assert len(task.upstream_task_ids) > 1


def test_openmetadata_workflows_exist_for_every_task(dagbag):
    import openmetadata_ingestion as module

    for name, _ in module.WORKFLOWS:
        assert (module.WORKFLOW_DIR / f"{name}.yaml").is_file(), name
    dag = dagbag.dags["openmetadata_ingestion"]
    assert {name for name, _ in module.WORKFLOWS} <= set(dag.task_ids)


@pytest.mark.parametrize(
    "output",
    ['log line\n{"drifted": true}\n', 'start\n{\n  "nested": {\n    "a": 1\n  }\n}\n'],
)
def test_last_json_reads_single_line_and_indented_output(output):
    from common import last_json

    assert last_json(output) in ({"drifted": True}, {"nested": {"a": 1}})


def test_last_json_rejects_output_without_result():
    from common import last_json

    with pytest.raises(ValueError):
        last_json("only logs\n")
