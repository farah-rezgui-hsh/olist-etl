"""Airflow DAG: incremental ETL for the Olist shop (Classic ETL + data warehouse).

Every 2 minutes the DAG checks the landing zone for new batches delivered by the
replay script and processes them:

  load_master_data -> detect_new_batches -> extract_transform -> check_staging
                   -> load_mart -> publish_serving -> finish_run
                                      (any failure) -> mark_run_failed
"""
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task

from olist_etl import mart, master_data, quality, serving, transform


def _run_id():
    return get_current_context()["run_id"]


@dag(
    dag_id="olist_etl",
    schedule="*/2 * * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20)},
    tags=["olist", "classic-etl"],
    doc_md=__doc__,
)
def olist_etl():

    @task
    def load_master_data():
        return master_data.load_master_data()

    @task.short_circuit
    def detect_new_batches(_master):
        batches = transform.detect_new_batches()
        if batches:
            serving.start_run(_run_id())
            print(f"{len(batches)} new batch(es): {batches}")
        else:
            print("no new batches - nothing to do")
        return batches          # empty list -> all downstream tasks are skipped

    @task
    def extract_transform(batches):
        return transform.extract_transform(_run_id(), batches)

    @task
    def check_staging(batches, _staged):
        return quality.check_staging(_run_id(), batches)

    @task
    def load_mart(batches, _checked):
        return mart.load_mart(_run_id(), batches)

    @task
    def publish_serving(batches, _loaded):
        return serving.publish(_run_id(), batches)

    @task
    def finish_run(batches, _published):
        serving.finish_run(_run_id(), batches, "success")

    @task(trigger_rule="one_failed", retries=0)
    def mark_run_failed(batches):
        serving.finish_run(_run_id(), batches, "failed")

    master = load_master_data()
    batches = detect_new_batches(master)
    staged = extract_transform(batches)
    checked = check_staging(batches, staged)
    loaded = load_mart(batches, checked)
    published = publish_serving(batches, loaded)
    done = finish_run(batches, published)
    failed = mark_run_failed(batches)
    [staged, checked, loaded, published, done] >> failed


olist_etl()