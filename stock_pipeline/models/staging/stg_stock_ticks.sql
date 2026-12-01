WITH source_rows AS (
    SELECT
        RAW_PAYLOAD:tick_id::STRING                AS tick_id,
        UPPER(TRIM(RAW_PAYLOAD:symbol::STRING))    AS symbol,
        RAW_PAYLOAD:price::FLOAT                   AS price,
        RAW_PAYLOAD:change_pct::FLOAT              AS change_pct,
        RAW_PAYLOAD:day_volume::NUMBER(38, 0)      AS day_volume,
        RAW_PAYLOAD:event_ts::TIMESTAMP_TZ         AS event_ts,
        RAW_PAYLOAD:ingested_at::TIMESTAMP_TZ      AS ingested_at,
        SOURCE_FILE                                AS source_file,
        FILE_ROW_NUMBER                            AS file_row_number,
        LOADED_AT                                  AS loaded_at
    FROM {{ source('raw_stream', 'stock_ticks_raw') }}
    WHERE RAW_PAYLOAD:tick_id IS NOT NULL
      AND RAW_PAYLOAD:symbol IS NOT NULL
      AND RAW_PAYLOAD:price IS NOT NULL
      AND RAW_PAYLOAD:event_ts IS NOT NULL
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY tick_id
            ORDER BY loaded_at DESC, ingested_at DESC, file_row_number DESC
        ) AS row_num
    FROM source_rows
)

SELECT
    tick_id,
    symbol,
    price,
    change_pct,
    day_volume,
    event_ts,
    ingested_at,
    source_file,
    file_row_number,
    loaded_at
FROM deduplicated
WHERE row_num = 1
