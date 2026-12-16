CREATE OR REPLACE FUNCTION core.guard_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' AND OLD.status = 'published' THEN
        RAISE EXCEPTION 'Опубликованный выпуск неизменяем' USING ERRCODE='23514';
    END IF;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    IF NEW.status = 'published' THEN
        IF TG_OP = 'INSERT' OR OLD.status <> 'running' THEN
            RAISE EXCEPTION 'Публикация возможна только из running' USING ERRCODE='23514';
        END IF;
        -- Уникальность шага и диапазон 1–14 обеспечены ключом и CHECK.
        IF (SELECT count(*) FROM core.forecasts WHERE run_id=NEW.run_id) <> 14 THEN
            RAISE EXCEPTION 'Для публикации требуется 14 шагов' USING ERRCODE='23514';
        END IF;
        NEW.finished_at := coalesce(NEW.finished_at, clock_timestamp());
    END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE TRIGGER guard_run BEFORE INSERT OR UPDATE OR DELETE ON core.forecast_runs
FOR EACH ROW EXECUTE FUNCTION core.guard_run();

CREATE OR REPLACE FUNCTION core.guard_step() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    parent bigint;
BEGIN
    IF TG_OP='UPDATE' AND NEW.run_id <> OLD.run_id THEN
        RAISE EXCEPTION 'Перенос шага в другой выпуск запрещён' USING ERRCODE='23514';
    END IF;
    parent := CASE WHEN TG_OP='DELETE' THEN OLD.run_id ELSE NEW.run_id END;
    -- Изменение шага и публикация сериализуются на строке выпуска.
    IF (SELECT status FROM core.forecast_runs WHERE run_id=parent FOR UPDATE) = 'published' THEN
        RAISE EXCEPTION 'Шаг опубликованного выпуска неизменяем' USING ERRCODE='23514';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;

CREATE OR REPLACE TRIGGER guard_step BEFORE INSERT OR UPDATE OR DELETE ON core.forecasts
FOR EACH ROW EXECUTE FUNCTION core.guard_step();
