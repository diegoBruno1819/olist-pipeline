-- staging/stg_orders.sql
-- Limpieza y tipado de la tabla raw de órdenes

with source as (
    select * from {{ source('raw', 'orders') }}
),

cleaned as (
    select
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp::timestamp                          as purchased_at,
        order_approved_at::timestamp                                as approved_at,
        order_delivered_carrier_date::timestamp                     as shipped_at,
        order_delivered_customer_date::timestamp                    as delivered_at,
        order_estimated_delivery_date::timestamp                    as estimated_delivery_at,

        -- métricas derivadas
        case
            when order_delivered_customer_date is not null
                 and order_estimated_delivery_date is not null
            then (order_delivered_customer_date::timestamp
                  - order_estimated_delivery_date::timestamp)
            else null
        end                                                         as delivery_delay,

        _ingested_at
    from source
    where order_id is not null
)

select * from cleaned
