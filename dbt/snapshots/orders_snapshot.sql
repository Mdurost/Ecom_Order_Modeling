{% snapshot orders_snapshot %}

{{
    config(
        target_schema='public',
        unique_key='order_id',
        strategy='timestamp',
        updated_at='order_purchase_timestamp'
    )
}}

SELECT * FROM public.orders

{% endsnapshot %}