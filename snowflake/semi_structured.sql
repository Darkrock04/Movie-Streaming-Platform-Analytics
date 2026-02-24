-- ============================================================
-- Snowflake – Semi-Structured Data Handling
-- VARIANT columns, JSON ingestion, FLATTEN, PARSE_JSON
-- ============================================================

-- ── 1. VARIANT Column – JSON event landing table ───────────
CREATE TABLE IF NOT EXISTS raw_streaming_events (
    event_id        VARCHAR(36)     DEFAULT UUID_STRING(),
    ingest_time     TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    source          VARCHAR(50)     DEFAULT 'kafka',
    payload         VARIANT         -- Stores raw JSON
);

-- ── 2. Insert sample JSON payloads ────────────────────────
INSERT INTO raw_streaming_events (payload) VALUES
(PARSE_JSON('{
    "view_id": "abc123",
    "user_id": "usr001",
    "movie": {
        "id": "mv001",
        "title": "Inception",
        "genre": "Sci-Fi",
        "imdb_score": 8.8
    },
    "device": { "type": "Mobile", "os": "iOS", "app_version": "4.2.1" },
    "session": {
        "start_time": "2026-02-24T10:30:00Z",
        "watch_duration_mins": 95,
        "completion_pct": 78.5,
        "quality": "FHD",
        "pauses": 2
    },
    "location": { "country": "US", "city": "New York", "timezone": "America/New_York" },
    "subscription_type": "Premium"
}')),
(PARSE_JSON('{
    "view_id": "def456",
    "user_id": "usr002",
    "movie": { "id": "mv002", "title": "The Dark Knight", "genre": "Action", "imdb_score": 9.0 },
    "device": { "type": "Smart TV", "os": "Tizen", "app_version": "3.8.0" },
    "session": {
        "start_time": "2026-02-24T19:15:00Z",
        "watch_duration_mins": 152,
        "completion_pct": 100.0,
        "quality": "4K",
        "pauses": 0
    },
    "location": { "country": "IN", "city": "Mumbai", "timezone": "Asia/Kolkata" },
    "subscription_type": "Standard"
}'));

-- ── 3. Query VARIANT fields directly ──────────────────────
SELECT
    event_id,
    ingest_time,
    payload:user_id::VARCHAR                                AS user_id,
    payload:movie:title::VARCHAR                           AS movie_title,
    payload:movie:genre::VARCHAR                           AS genre,
    payload:movie:imdb_score::FLOAT                        AS imdb_score,
    payload:session:watch_duration_mins::INTEGER           AS watch_duration,
    payload:session:completion_pct::FLOAT                  AS completion_pct,
    payload:session:quality::VARCHAR                       AS quality,
    payload:device:type::VARCHAR                           AS device_type,
    payload:location:country::VARCHAR                      AS country,
    payload:subscription_type::VARCHAR                     AS subscription_type
FROM raw_streaming_events;

-- ── 4. FLATTEN – Explode nested arrays ────────────────────
-- Suppose each event has an array of "ads_watched"
INSERT INTO raw_streaming_events (payload) VALUES
(PARSE_JSON('{
    "view_id": "ghi789",
    "user_id": "usr003",
    "ads_watched": [
        { "ad_id": "ad01", "duration_secs": 30, "skipped": false },
        { "ad_id": "ad02", "duration_secs": 15, "skipped": true },
        { "ad_id": "ad03", "duration_secs": 60, "skipped": false }
    ],
    "subscription_type": "Free"
}'));

-- Lateral FLATTEN to explode the ads_watched array
SELECT
    e.payload:view_id::VARCHAR          AS view_id,
    e.payload:user_id::VARCHAR          AS user_id,
    ad.value:ad_id::VARCHAR             AS ad_id,
    ad.value:duration_secs::INTEGER     AS duration_secs,
    ad.value:skipped::BOOLEAN           AS was_skipped
FROM raw_streaming_events e,
     LATERAL FLATTEN(INPUT => e.payload:ads_watched) ad
WHERE e.payload:ads_watched IS NOT NULL;

-- ── 5. FLATTEN array of genres ────────────────────────────
-- Movie with multiple genres as array
INSERT INTO raw_streaming_events (payload) VALUES
(PARSE_JSON('{
    "movie_id": "mv099",
    "title": "Interstellar",
    "genres": ["Sci-Fi", "Drama", "Adventure"],
    "cast": ["Matthew McConaughey", "Anne Hathaway", "Jessica Chastain"]
}'));

SELECT
    e.payload:title::VARCHAR      AS movie,
    g.value::VARCHAR              AS genre,
    c.value::VARCHAR              AS cast_member,
    g.index                       AS genre_position
FROM raw_streaming_events e,
     LATERAL FLATTEN(INPUT => e.payload:genres) g,
     LATERAL FLATTEN(INPUT => e.payload:cast)   c
WHERE e.payload:title IS NOT NULL
ORDER BY g.index;

-- ── 6. Transform VARIANT → Relational (ETL inside Snowflake) ─
CREATE TABLE IF NOT EXISTS fact_views_from_json AS
SELECT
    UUID_STRING()                                    AS view_id,
    current_timestamp()                              AS loaded_at,
    e.payload:user_id::VARCHAR                       AS user_id,
    e.payload:movie:id::VARCHAR                      AS movie_id,
    e.payload:session:start_time::TIMESTAMP_NTZ      AS start_time,
    e.payload:session:watch_duration_mins::INTEGER   AS watch_duration_mins,
    e.payload:session:completion_pct::FLOAT          AS completion_pct,
    e.payload:session:quality::VARCHAR               AS quality_stream,
    e.payload:device:type::VARCHAR                   AS device_type,
    e.payload:location:country::VARCHAR              AS country,
    e.payload:subscription_type::VARCHAR             AS subscription_type,
    e.payload                                        AS raw_payload  -- Keep original for lineage
FROM raw_streaming_events e
WHERE e.payload:view_id IS NOT NULL;

-- ── 7. OBJECT_CONSTRUCT – Build JSON from relational columns ─
SELECT
    OBJECT_CONSTRUCT(
        'user_id',    user_id,
        'country',    country,
        'session',    OBJECT_CONSTRUCT(
                          'watch_duration_mins', watch_duration_mins,
                          'completion_pct',      completion_pct,
                          'quality',             quality_stream
                      )
    ) AS event_json
FROM fact_views_from_json;

-- ── 8. CHECK variant column sizes ─────────────────────────
SELECT
    COUNT(*)                                                AS total_events,
    AVG(OBJECT_KEYS(payload)::ARRAY)                        AS avg_payload_keys,
    MAX(LENGTH(payload::VARCHAR))                           AS max_payload_size_chars
FROM raw_streaming_events;
