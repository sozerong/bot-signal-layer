"""GH Archive 하루치 받기 (implementation_design.md 6절 ingest_gh).

매일 03:00 UTC에 전날(UTC) 시간 파일 24개를 받고(동시 4개) 다 받으면 Asset raw.gharchive에 그날을 싣는다 (결정 41).
03:00은 GH Archive가 전날 23시 파일을 올릴 여유다. 손으로 돌릴 때는 params.day에 날짜를 주면 그날을 받는다(놓친 날 채우기).
2024-07-15 ~ 21(지금 숫자의 기준 7일)은 2026-11-17에 catchup으로 이미 받았다. 그 실행 기록은 Airflow에 남아 있다.
받기는 기존 ingest.py 그대로다(완료된 파티션은 건너뜀). 그래서 이미 받은 날을 다시 돌려도 아무것도 다시 받지 않는다.
"""
import datetime

import pendulum
from airflow.sdk import DAG, Param, task

from assets import RAW_GH
from alerting import log_retry, notify_failure
from jobs import job

# 받을 날: params.day가 있으면 그날, 없으면 실행 시각(run_after)의 전날. 수동 실행은 logical_date가 없어 run_after를 쓴다
DAY = "{{ params.day or macros.ds_add(dag_run.run_after | ds, -1) }}"

with DAG(
    dag_id="ingest_gh",
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 11, 24, tz="UTC"),
    catchup=False,  # PC가 꺼져 놓친 날은 채우지 않고 실행 기록에 누락으로 남긴다 (결정 41). 채울 때는 params.day로 손으로
    max_active_runs=1,
    max_active_tasks=4,  # 동시 4개 (M-1과 같은 연결 수)
    # 받기만 3번 다시 (결정 40). 다 받은 파티션은 건너뛰므로 다시 돌아도 안전하다(guarantees.md 수집 멱등).
    # 원천에 아직 없는 시간 파일(404)은 실패가 아니라 missing으로 끝나 재시도 대상이 아니다 (ingest.py fetch_hour)
    default_args={"retries": 3, "retry_delay": pendulum.duration(minutes=10),
                  "on_failure_callback": notify_failure, "on_retry_callback": log_retry},
    params={"day": Param("", type="string", description="받을 날짜 YYYY-MM-DD (비우면 전날)")},
    tags=["ingest"],
):
    hours = [job(f"fetch_hour_{h:02d}", f"python ingest.py fetch {DAY}T{h:02d} {DAY}T{h:02d} --root raw", mem="2g")
             for h in range(24)]

    @task(outlets=[RAW_GH])
    def publish(*, outlet_events, params, dag_run):
        day = params["day"] or (dag_run.run_after - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
        outlet_events[RAW_GH].extra = {"day": day}
        print("실은 날:", day)

    hours >> publish()
