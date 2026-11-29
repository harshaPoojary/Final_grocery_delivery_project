{% snapshot snap_grocery_orders %}

{{
    config(
        target_schema='snapshot',
        unique_key='order_id',
        strategy='check',
        check_cols='all'
    )
}}

SELECT *
FROM {{ ref('int_grocery_orders_merged') }}

{% endsnapshot %}