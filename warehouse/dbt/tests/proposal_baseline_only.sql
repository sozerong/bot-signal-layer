-- 보증: 지표별 정책 제안은 기준 7일(dbt_project.yml baseline_days)만으로 계산한다 (F-29).
-- 매일 받는 최신 날이 섞이면 n_days가 7을 넘어 빌드가 실패한다. 적은 쪽은 막지 않는다(CI 표본은 하루뿐, F-30)
select source, metric, n_days
from {{ ref('metric_policy_proposal') }}
where n_days > date_diff('day', date '{{ var("baseline_days")[0] }}', date '{{ var("baseline_days")[1] }}') + 1
