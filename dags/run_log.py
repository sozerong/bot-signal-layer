"""정기 실행 기록 한 줄 (결정 41). 매일 23:00 UTC에 전날 받은 데이터의 하루를 logs/run_log.csv에 적는다(scripts/run_log.py).

catchup: PC가 꺼져 있던 날도 다시 켜지면 그날 줄을 적는다. 받지 못한 날은 받은 줄 0, 시간 ok 0으로 남아 누락이 보인다.
"""
import pendulum
from airflow.sdk import DAG

from alerting import notify_failure
from jobs import job

with DAG(
    dag_id="run_log",
    schedule="0 23 * * *",
    start_date=pendulum.datetime(2026, 11, 24, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 1, "on_failure_callback": notify_failure},
    tags=["ops"],
):
    # 23:00에 도는 실행은 그날 03:00에 받은 전날을 적는다
    job("run_log", "python -m scripts.run_log {{ macros.ds_add(dag_run.run_after | ds, -1) }}", mem="2g")
