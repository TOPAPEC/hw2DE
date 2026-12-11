from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from src import pipeline as p


def batch():
    return get_current_context()["params"]["batch_id"]


@dag(dag_id="usgs_pipeline", start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
     schedule=None, catchup=False, max_active_runs=1,
     params={"batch_id": Param("b01", type="string", pattern="^[a-z0-9_-]+$")},
     default_args={"retries": 1, "retry_delay": timedelta(seconds=15)})
def usgs():
    @task
    def extract():
        p.extract(batch())

    @task
    def dbt_models():
        p.transform()

    @task(retries=0)
    def check_quality():
        p.quality(batch())

    @task
    def load_ods():
        p.load(batch())

    extract() >> dbt_models() >> check_quality() >> load_ods()


usgs()
