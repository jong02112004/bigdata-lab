# project/

캡스톤 코드가 들어가는 곳입니다. 컨테이너 안에서는 `/project` 로 보입니다.

```
project/
├── jobs/
│   ├── generate_events.py     ← 데이터 생성기 (완성본)
│   ├── bronze_to_silver.py    ← TODO: 모듈 07 잡을 바탕으로 작성
│   └── silver_to_gold.py      ← TODO: sql/ 의 마트 SQL을 날짜별로 실행
└── sql/
    ├── gold_daily_brand_sales.sql   ← TODO
    ├── gold_daily_funnel.sql        ← TODO
    └── gold_user_sessions.sql       ← TODO
```

실행 예:
```bash
docker compose exec spark-master spark-submit /project/jobs/bronze_to_silver.py --date 2026-11-01
docker compose exec spark-master spark-submit /project/jobs/silver_to_gold.py --date 2026-11-01
```
