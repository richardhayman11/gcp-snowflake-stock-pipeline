{{
    config(
        materialized='incremental',
        unique_key=['symbol', 'candle_minute'],
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

WITH staged_ticks AS (
    SELECT
        symbol,
        price,
        change_pct,
        day_volume,
        event_ts,
        DATE_TRUNC('minute', event_ts) AS candle_minute
    FROM {{ ref('stg_stock_ticks') }}
    {% if is_incremental() %}
    -- Reprocess current and previous minute so late-arriving ticks update the candle cleanly
    WHERE DATE_TRUNC('minute', event_ts) >= (
        SELECT DATEADD('minute', -2, COALESCE(MAX(candle_minute), '1970-01-01'::TIMESTAMP_TZ))
        FROM {{ this }}
    )
    {% endif %}
),

ordered_in_minute AS (
    SELECT
        symbol,
        candle_minute,
        price,
        change_pct,
        day_volume,
        event_ts,
        ROW_NUMBER() OVER (
            PARTITION BY symbol, candle_minute
            ORDER BY event_ts ASC
        ) AS asc_rn,
        ROW_NUMBER() OVER (
            PARTITION BY symbol, candle_minute
            ORDER BY event_ts DESC
        ) AS desc_rn
    FROM staged_ticks
),

aggregated AS (
    SELECT
        symbol,
        candle_minute,
        MAX(CASE WHEN asc_rn = 1 THEN price END)     AS open_price,
        MAX(price)                                   AS high_price,
        MIN(price)                                   AS low_price,
        MAX(CASE WHEN desc_rn = 1 THEN price END)    AS close_price,
        MAX(CASE WHEN desc_rn = 1 THEN change_pct END) AS latest_change_pct,
        MAX(day_volume)                              AS max_day_volume,
        COUNT(*)                                     AS tick_count,
        AVG(price)                                   AS avg_tick_price,
        MIN(event_ts)                                AS first_tick_at,
        MAX(event_ts)                                AS last_tick_at
    FROM ordered_in_minute
    GROUP BY symbol, candle_minute
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['symbol', 'candle_minute']) if false else "symbol || '_' || TO_VARCHAR(candle_minute, 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')" }} AS ohlc_1m_id,
    symbol,
    candle_minute,
    open_price,
    high_price,
    low_price,
    close_price,
    (close_price - open_price) AS candle_change_abs,
    CASE
        WHEN open_price IS NOT NULL AND open_price != 0
        THEN ((close_price - open_price) / open_price) * 100
        ELSE NULL
    END AS candle_change_pct,
    avg_tick_price,
    max_day_volume,
    tick_count,
    first_tick_at,
    last_tick_at,
    CURRENT_TIMESTAMP() AS dbt_updated_at
FROM aggregated
