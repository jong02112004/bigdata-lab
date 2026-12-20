-- TODO: 일 x 브랜드 x 카테고리별 구매 건수, 매출, 구매자 수
-- '{{ date }}' 는 silver_to_gold.py 가 실행 날짜로 바꿔 줍니다.
SELECT
  dt,
  brand
  -- , ...
FROM iceberg.silver.events
WHERE dt = DATE '{{ date }}'
  AND event_type = 'purchase'
GROUP BY dt, brand
