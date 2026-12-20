-- TODO: 세션 마트. 힌트:
--   1) user_id 별 event_ts 정렬, LAG 로 이전 이벤트와의 간격
--   2) 간격 > 30분이면 새 세션 시작 (1), 아니면 0
--   3) SUM(새 세션 시작) OVER (PARTITION BY user_id ORDER BY event_ts) = 세션 번호
--   4) 세션별 집계
--   * 날짜 경계(자정을 넘는 세션)를 어떻게 처리할지 설계 문서에 결정 남기기
SELECT 1 AS todo
