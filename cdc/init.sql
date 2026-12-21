BEGIN;

CREATE TABLE public.products (
    id BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0)
);

ALTER TABLE public.products REPLICA IDENTITY FULL;

CREATE PUBLICATION shop_products FOR TABLE public.products;

INSERT INTO public.products (id, name, price)
VALUES (42, 'Mechanical keyboard', 500.00);

COMMIT;
