import os
import tempfile

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp())
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["REVENUEOS_SOURCES"] = "hubspot,outreach"

import pytest

pytest.importorskip("airflow")

DAGS = os.path.join(os.path.dirname(__file__), "..", "dags")


def test_dag_imports_cleanly_and_has_the_expected_shape():
    import inspect
    try:  # Airflow 3
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:  # Airflow 2
        from airflow.models.dagbag import DagBag
    kw = {"include_examples": False} if "include_examples" in inspect.signature(DagBag.__init__).parameters else {}
    bag = DagBag(dag_folder=DAGS, **kw)
    assert bag.import_errors == {}
    dag = bag.dags.get("revenueos_ingest")  # parsed from the file; no metadata DB needed
    assert dag is not None and set(dag.task_ids) == {"ingest", "quality", "freshness"}
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.default_args["retries"] == 3 and dag.default_args["retry_exponential_backoff"] is True
    ingest, quality, freshness = (dag.get_task(t) for t in ("ingest", "quality", "freshness"))
    assert "quality" in ingest.downstream_task_ids and "freshness" in quality.downstream_task_ids
    assert "tags" in dir(dag) and "revenueos" in dag.tags
