-- marts/fct_sales_summary.sql
-- Tabla de hechos principal: resumen de ventas por día y estado
-- Esta es la tabla que alimenta el dashboard de negocio

with orders as (
    select * from {{ ref('stg_orders') }}
    where order_status = 'delivered'
),

items as (
    select * from {{ ref('stg_order_items') }}
),

payments as (
    select
        order_id,
        sum(payment_value::numeric(10,2))   as total_paid,
        count(distinct payment_type)        as payment_methods_used,
        max(payment_installments)           as max_installments
    from {{ source('raw', 'order_payments') }}
    group by 1
),

reviews as (
    select
        order_id,
        avg(review_score)::numeric(3,2)     as avg_review_score
    from {{ source('raw', 'order_reviews') }}
    group by 1
),

items_agg as (
    select
        order_id,
        count(*)                            as items_count,
        sum(price)                          as items_revenue,
        sum(freight_value)                  as freight_revenue,
        sum(total_amount)                   as gross_revenue
    from items
    group by 1
),

final as (
    select
        o.order_id,
        o.customer_id,
        date_trunc('day', o.purchased_at)   as order_date,
        date_trunc('week', o.purchased_at)  as order_week,
        date_trunc('month', o.purchased_at) as order_month,

        i.items_count,
        i.items_revenue,
        i.freight_revenue,
        i.gross_revenue,
        p.total_paid,
        p.payment_methods_used,
        p.max_installments,
        r.avg_review_score,

        extract(epoch from o.delivery_delay) / 3600  as delivery_delay_hours,
        case
            when o.delivery_delay < interval '0' then 'early'
            when o.delivery_delay = interval '0' then 'on_time'
            when o.delivery_delay <= interval '2 days' then 'slightly_late'
            else 'very_late'
        end                                           as delivery_status

    from orders o
    left join items_agg  i using (order_id)
    left join payments   p using (order_id)
    left join reviews    r using (order_id)
)

select * from final
