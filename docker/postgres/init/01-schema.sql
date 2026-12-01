-- database: public / schema: hub
-- disaster-axhub-pipeline 의 알림 계약을 따라 한다.
--   NiFi 가 실행 상태를 03(적재 완료)으로 바꾸면 → pg_notify('axhub_execution_loaded', execution_id)
--   검증 앱이 검증을 끝내면                     → pg_notify('axhub_validate_done', execution_id)
CREATE SCHEMA IF NOT EXISTS hub;

-- 수집·적재 실행 1건 (pipeline.data_collection_execution 축소판)
-- execution_status: 01 수집 중 / 03 전부 적재 / 04 일부 적재 / 05 실패
CREATE TABLE IF NOT EXISTS hub.data_collection_execution (
    execution_id     BIGSERIAL   PRIMARY KEY,
    execution_status VARCHAR(2)  NOT NULL DEFAULT '01',
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ
);

-- 원천 테이블: NiFi(PutDatabaseRecord)가 적재한다. 값은 검증 전이라 모두 text 로 받는다.
CREATE TABLE IF NOT EXISTS hub.raw_table (
    id          BIGSERIAL    PRIMARY KEY,
    excn_sn     BIGINT       NOT NULL REFERENCES hub.data_collection_execution (execution_id),
    user_id     VARCHAR(100),
    user_name   VARCHAR(200),
    email       VARCHAR(300),
    amount      VARCHAR(100),
    proc_status VARCHAR(10)  NOT NULL DEFAULT 'READY',  -- READY / SUCCESS / FAIL / ERROR
    error_msg   VARCHAR(1000),
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS ix_raw_table_excn_status ON hub.raw_table (excn_sn, proc_status);

-- 검증 테이블: 스프링 앱이 검증을 통과한 원천 데이터를 타입 변환해서 넣는다.
CREATE TABLE IF NOT EXISTS hub.vldt_table (
    id         BIGSERIAL     PRIMARY KEY,
    raw_id     BIGINT        NOT NULL UNIQUE REFERENCES hub.raw_table (id),
    excn_sn    BIGINT        NOT NULL,
    user_id    VARCHAR(50)   NOT NULL,
    user_name  VARCHAR(100)  NOT NULL,
    email      VARCHAR(200)  NOT NULL,
    amount     NUMERIC(15,2) NOT NULL,
    vldt_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_vldt_table_excn ON hub.vldt_table (excn_sn);

-- db/functions/notify_execution_loaded.sql 과 같은 트리거
-- 실행 상태가 03·04 로 바뀌면 axhub_execution_loaded 채널로 execution_id 를 알린다. (커밋 시점에 전달)
CREATE OR REPLACE FUNCTION hub.notify_execution_loaded()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('axhub_execution_loaded', NEW.execution_id::text);
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS execution_loaded_notify ON hub.data_collection_execution;
CREATE TRIGGER execution_loaded_notify
    AFTER UPDATE OF execution_status ON hub.data_collection_execution
    FOR EACH ROW
    WHEN (NEW.execution_status IN ('03', '04') AND OLD.execution_status IS DISTINCT FROM NEW.execution_status)
    EXECUTE FUNCTION hub.notify_execution_loaded();
