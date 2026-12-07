CREATE SCHEMA stg;
CREATE SCHEMA ods;

CREATE TABLE stg.usgs_batches (
    batch_id text PRIMARY KEY,
    sha256 text NOT NULL,
    payload jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ods.applied_batches (
    batch_id text PRIMARY KEY REFERENCES stg.usgs_batches,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ods.earthquake_revisions (
    event_id text NOT NULL,
    source_updated_at timestamptz NOT NULL,
    occurred_at timestamptz NOT NULL,
    magnitude numeric NOT NULL,
    place text,
    longitude numeric NOT NULL,
    latitude numeric NOT NULL,
    depth_km numeric NOT NULL,
    PRIMARY KEY (event_id, source_updated_at)
);

CREATE TABLE ods.earthquake_history (
    event_id text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    is_current boolean GENERATED ALWAYS AS (valid_to IS NULL) STORED,
    occurred_at timestamptz NOT NULL,
    magnitude numeric NOT NULL,
    place text,
    longitude numeric NOT NULL,
    latitude numeric NOT NULL,
    depth_km numeric NOT NULL,
    PRIMARY KEY (event_id, valid_from),
    CHECK (valid_to > valid_from)
);

CREATE UNIQUE INDEX earthquake_history_one_current
    ON ods.earthquake_history (event_id) WHERE is_current;

CREATE VIEW ods.earthquakes AS
SELECT event_id, occurred_at, magnitude, place, longitude, latitude, depth_km,
       valid_from AS valid_since
FROM ods.earthquake_history
WHERE is_current;

CREATE VIEW stg.usgs_features AS
SELECT batch_id, feature
FROM stg.usgs_batches
CROSS JOIN LATERAL jsonb_array_elements(
    CASE WHEN jsonb_typeof(payload->'features') = 'array'
         THEN payload->'features' ELSE '[]'::jsonb END
) AS feature;

CREATE VIEW stg.usgs_typed AS
SELECT batch_id,
       btrim(feature->>'id') AS event_id,
       to_timestamp((feature#>>'{properties,updated}')::numeric / 1000) AS source_updated_at,
       to_timestamp((feature#>>'{properties,time}')::numeric / 1000) AS occurred_at,
       (feature#>>'{properties,mag}')::numeric AS magnitude,
       nullif(btrim(feature#>>'{properties,place}'), '') AS place,
       (feature#>>'{geometry,coordinates,0}')::numeric AS longitude,
       (feature#>>'{geometry,coordinates,1}')::numeric AS latitude,
       (feature#>>'{geometry,coordinates,2}')::numeric AS depth_km
FROM stg.usgs_features;

CREATE FUNCTION stg.check_batch(target_batch text)
RETURNS TABLE (feature_count bigint, invalid_features bigint, duplicate_revisions bigint)
LANGUAGE sql STABLE AS $$
    WITH features AS (
        SELECT btrim(feature->>'id') AS event_id,
               feature#>'{properties,updated}' AS revision_time,
               feature#>'{geometry,coordinates,1}' AS latitude
        FROM stg.usgs_features
        WHERE batch_id = target_batch
    )
    SELECT count(*),
           count(*) FILTER (WHERE jsonb_typeof(latitude) IS DISTINCT FROM 'number'
                                  OR latitude NOT BETWEEN '-90'::jsonb AND '90'::jsonb),
           count(*) - count(DISTINCT (event_id, revision_time))
    FROM features
$$;

CREATE FUNCTION ods.apply_batch(target_batch text)
RETURNS TABLE (revisions_added bigint, events_rebuilt bigint, replay boolean)
LANGUAGE plpgsql AS $$
DECLARE
    changed_ids text[];
BEGIN
    -- Сериализуем merge даже при ручном запуске нескольких экземпляров.
    PERFORM pg_advisory_xact_lock(260202);
    IF EXISTS (SELECT 1 FROM ods.applied_batches b WHERE b.batch_id = target_batch) THEN
        RETURN QUERY SELECT 0::bigint, 0::bigint, true;
        RETURN;
    END IF;

    IF EXISTS (
        SELECT 1
        FROM stg.usgs_typed incoming
        JOIN ods.earthquake_revisions saved USING (event_id, source_updated_at)
        WHERE incoming.batch_id = target_batch
          AND ROW(incoming.occurred_at, incoming.magnitude, incoming.place,
                  incoming.longitude, incoming.latitude, incoming.depth_km)
              IS DISTINCT FROM
              ROW(saved.occurred_at, saved.magnitude, saved.place,
                  saved.longitude, saved.latitude, saved.depth_km)
    ) THEN
        RAISE EXCEPTION 'Пакет % содержит конфликт атрибутов для уже известной версии', target_batch;
    END IF;

    WITH inserted AS (
        INSERT INTO ods.earthquake_revisions
        SELECT event_id, source_updated_at, occurred_at, magnitude, place, longitude, latitude, depth_km
        FROM stg.usgs_typed WHERE batch_id = target_batch
        ON CONFLICT (event_id, source_updated_at) DO NOTHING
        RETURNING event_id
    )
    SELECT count(*), array_agg(DISTINCT event_id)
    INTO revisions_added, changed_ids FROM inserted;

    DELETE FROM ods.earthquake_history WHERE event_id = ANY(changed_ids);

    INSERT INTO ods.earthquake_history
        (event_id, valid_from, valid_to, occurred_at, magnitude, place, longitude, latitude, depth_km)
    WITH ordered AS (
        SELECT *,
               row_number() OVER chronology AS revision_number,
               lag(occurred_at) OVER chronology AS prev_occurred_at,
               lag(magnitude) OVER chronology AS prev_magnitude,
               lag(place) OVER chronology AS prev_place,
               lag(longitude) OVER chronology AS prev_longitude,
               lag(latitude) OVER chronology AS prev_latitude,
               lag(depth_km) OVER chronology AS prev_depth_km
        FROM ods.earthquake_revisions WHERE event_id = ANY(changed_ids)
        WINDOW chronology AS (PARTITION BY event_id ORDER BY source_updated_at)
    ), changes AS (
        SELECT * FROM ordered
        WHERE revision_number = 1 OR
              ROW(occurred_at, magnitude, place, longitude, latitude, depth_km)
              IS DISTINCT FROM
              ROW(prev_occurred_at, prev_magnitude, prev_place, prev_longitude, prev_latitude, prev_depth_km)
    )
    SELECT event_id, source_updated_at,
           lead(source_updated_at) OVER (PARTITION BY event_id ORDER BY source_updated_at),
           occurred_at, magnitude, place, longitude, latitude, depth_km
    FROM changes;

    INSERT INTO ods.applied_batches (batch_id) VALUES (target_batch);
    RETURN QUERY SELECT revisions_added, coalesce(cardinality(changed_ids), 0)::bigint, false;
END
$$;
