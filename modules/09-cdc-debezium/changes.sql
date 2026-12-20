-- 모듈 09 실습: 원천 DB 에서 변경 만들기 (psql 로 실행)
-- 실행: docker compose exec source-db psql -U shop -d shop -f /modules/09-cdc-debezium/changes.sql

-- [1] 새 주문 3건 (op = c)
INSERT INTO orders (user_id, product_id, amount, status) VALUES
  (500000001, 1000001, 25000, 'created'),
  (500000002, 1000002, 48000, 'created'),
  (500000003, 1000003, 12000, 'created');

-- [2] 기존 주문 1~3번 결제 완료 (op = u). 1번은 짧은 시간에 두 번 바뀜
UPDATE orders SET status = 'paid',    updated_at = now() WHERE order_id IN (1, 2, 3);
UPDATE orders SET status = 'shipped', updated_at = now() WHERE order_id = 1;

-- [3] 금액 정정 (op = u)
UPDATE orders SET amount = amount - 1000, updated_at = now() WHERE order_id = 2;

-- [4] 주문 삭제 (op = d)
DELETE FROM orders WHERE order_id = 3;

SELECT status, count(*) FROM orders GROUP BY status ORDER BY status;
