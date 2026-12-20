-- 원천 서비스 DB (주문 서비스 역할). Debezium 이 이 DB 의 변경을 읽습니다.
CREATE TABLE public.orders (
  order_id    BIGSERIAL PRIMARY KEY,
  user_id     BIGINT       NOT NULL,
  product_id  BIGINT       NOT NULL,
  amount      INTEGER      NOT NULL,
  status      VARCHAR(20)  NOT NULL DEFAULT 'created',   -- created / paid / shipped / cancelled
  updated_at  TIMESTAMP    NOT NULL DEFAULT now()
);
-- UPDATE/DELETE 때 '변경 전' 값 전체를 이벤트에 담기 위한 설정
ALTER TABLE public.orders REPLICA IDENTITY FULL;

INSERT INTO public.orders (user_id, product_id, amount, status)
SELECT 500000000 + (random() * 1000)::int, 1000000 + (random() * 500)::int, (10 + random() * 990)::int * 100, 'created'
FROM generate_series(1, 100);
