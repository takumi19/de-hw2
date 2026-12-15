\getenv reader_password BI_PASSWORD
BEGIN;
CREATE SCHEMA IF NOT EXISTS dm;
CREATE TABLE IF NOT EXISTS dm.daily (
    day date NOT NULL,
    depth_band text NOT NULL,
    events bigint NOT NULL CHECK (events > 0),
    max_mag numeric NOT NULL,
    depth_sum numeric NOT NULL,
    PRIMARY KEY (day, depth_band)
);

-- Очередь изменённых дней фиксируется в транзакции обновления ODS.
CREATE TABLE IF NOT EXISTS dm.pending_days (day date PRIMARY KEY);
CREATE OR REPLACE FUNCTION dm.mark_day() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO dm.pending_days
    SELECT (OLD.occurred_at AT TIME ZONE 'UTC')::date WHERE OLD.is_current
    UNION
    SELECT (NEW.occurred_at AT TIME ZONE 'UTC')::date WHERE NEW.is_current
    ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;

CREATE OR REPLACE TRIGGER queue_daily AFTER INSERT OR UPDATE OR DELETE ON ods.earthquake_history
    FOR EACH ROW EXECUTE FUNCTION dm.mark_day();

-- При первом запуске учитываем уже загруженные пакеты ДЗ-2.
INSERT INTO dm.pending_days
SELECT DISTINCT (occurred_at AT TIME ZONE 'UTC')::date FROM ods.earthquakes
WHERE NOT EXISTS (SELECT FROM dm.daily)
ON CONFLICT DO NOTHING;

CREATE INDEX IF NOT EXISTS current_event_time ON ods.earthquake_history (occurred_at)
    WHERE is_current;

CREATE OR REPLACE FUNCTION dm.refresh_daily() RETURNS integer LANGUAGE plpgsql AS $$
DECLARE
    d date;
    refreshed integer := 0;
BEGIN
    -- Тот же ключ, что в ods.apply_batch. Новые изменения не потеряются во время пересчёта.
    PERFORM pg_advisory_xact_lock(260202);
    FOR d IN DELETE FROM dm.pending_days RETURNING day LOOP
        DELETE FROM dm.daily WHERE day = d;
        INSERT INTO dm.daily (day, depth_band, events, max_mag, depth_sum)
        SELECT d, CASE WHEN depth_km < 70 THEN 'Мелкие'
                       WHEN depth_km < 300 THEN 'Средние' ELSE 'Глубокие' END,
               count(*), max(magnitude), sum(depth_km)
        FROM ods.earthquakes
        WHERE occurred_at >= d::timestamp AT TIME ZONE 'UTC'
          AND occurred_at < (d + 1)::timestamp AT TIME ZONE 'UTC'
          AND magnitude >= 5 AND depth_km >= 0
        GROUP BY 2;
        refreshed := refreshed + 1;
    END LOOP;
    RETURN refreshed;
END $$;

CREATE OR REPLACE FUNCTION dm.check_daily() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM dm.daily GROUP BY day, depth_band HAVING count(*) > 1) THEN
        RAISE EXCEPTION 'Повтор ключа витрины';
    END IF;
    IF (SELECT coalesce(sum(events), 0) FROM dm.daily) <>
       (SELECT count(*) FROM ods.earthquakes WHERE magnitude >= 5 AND depth_km >= 0) THEN
        RAISE EXCEPTION 'Количество событий расходится с ODS';
    END IF;
END $$;

SELECT dm.refresh_daily();
SELECT dm.check_daily();
SELECT 'CREATE ROLE seismic_reader LOGIN' WHERE NOT EXISTS
    (SELECT FROM pg_roles WHERE rolname = 'seismic_reader') \gexec
ALTER ROLE seismic_reader PASSWORD :'reader_password';
GRANT USAGE ON SCHEMA dm TO seismic_reader;
GRANT SELECT ON dm.daily TO seismic_reader;
REVOKE EXECUTE ON FUNCTION dm.refresh_daily() FROM PUBLIC;
COMMIT;
