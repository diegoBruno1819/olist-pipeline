-- marts/dim_seller_performance.sql
-- Dimensión de vendedores con métricas de performance agregadas
-- Útil para identificar top sellers y detectar vendedores problemáticos

with sellers as (
    select * from {{ source('raw', 'sellers') }}
),

sales as (
    select * from {{ ref('fct_sales_summary') }}
),

items as (
    select * from {{ ref('stg_order_items') }}
),

seller_metrics as (
    select
        i.seller_id,
        count(distinct i.order_id)              as total_orders,
        count(*)                                as total_items_sold,
        sum(i.price)                            as total_revenue,
        avg(i.price)                            as avg_item_price,
        sum(i.freight_value)                    as total_freight_charged,
        avg(s.avg_review_score)                 as avg_review_score,
        min(s.order_date)                       as first_sale_date,
        max(s.order_date)                       as last_sale_date,
        count(distinct date_trunc('month', s.order_date)) as active_months
    from items i
    left join sales s using (order_id)
    group by 1
),

final as (
    select
        sm.seller_id,
        sel.seller_city,
        sel.seller_state,
        sm.total_orders,
        sm.total_items_sold,
        sm.total_revenue,
        sm.avg_item_price,
        sm.total_freight_charged,
        round(sm.avg_review_score, 2)           as avg_review_score,
        sm.first_sale_date,
        sm.last_sale_date,
        sm.active_months,
        sm.total_revenue / nullif(sm.active_months, 0) as avg_monthly_revenue,

        case
            when sm.avg_review_score >= 4.5 and sm.total_orders >= 100 then 'top_seller'
            when sm.avg_review_score >= 4.0 then 'good_seller'
            when sm.avg_review_score >= 3.0 then 'average_seller'
            else 'at_risk'
        end as seller_tier

    from seller_metrics sm
    left join sellers sel using (seller_id)
)

select * from final
