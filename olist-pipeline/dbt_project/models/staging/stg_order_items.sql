-- staging/stg_order_items.sql

with source as (
    select * from {{ source('raw', 'order_items') }}
),

cleaned as (
    select
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date::timestamp      as shipping_limit_at,
        price::numeric(10,2)                as price,
        freight_value::numeric(10,2)        as freight_value,
        price::numeric(10,2)
            + freight_value::numeric(10,2)  as total_amount
    from source
    where order_id is not null
      and price > 0
)

select * from cleaned
