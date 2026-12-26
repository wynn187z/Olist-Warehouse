-- Lấy duy nhất 1 dòng mới nhất từ raw.sim_clock (append-only theo CDC)
-- để tránh nhân dòng khi CROSS JOIN ở tầng view BI.
SELECT
    sim_now::timestamp AS sim_now,
    _ingested_at
FROM {{ source('raw', 'sim_clock') }}
WHERE _op <> 'd'
ORDER BY _lsn DESC, _ts_ms DESC, _kafka_offset DESC
LIMIT 1
