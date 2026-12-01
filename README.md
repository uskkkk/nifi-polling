# nifi-polling-test

NiFi 2.13 + Spring Boot 4.2 + PostgreSQL(latest) 테스트.
disaster-axhub-pipeline 의 pg_notify 계약(채널 이름, payload = `execution_id`)을 그대로 따른다.

## 흐름

POST 연결은 응답할 때까지 열려 있다.

```
client ──POST :8081/ingest──▶ NiFi
   1. 수집 실행 생성          hub.data_collection_execution (status 01) → execution_id
   2. 원천 적재               hub.raw_table (excn_sn = execution_id)
   3. 실행 상태 03            트리거 → pg_notify('axhub_execution_loaded', execution_id)
   4. Wait (signal = execution_id, 30초)
                                   │
                 Spring app (validate 역할)
                   LISTEN axhub_execution_loaded
                   raw_table 검증 → 통과 행 hub.vldt_table INSERT
                   같은 트랜잭션에서 pg_notify('axhub_validate_done', execution_id)
                                   │
   NiFi ExecuteGroovyScript: LISTEN axhub_validate_done → Notify(signal = execution_id)
   5. Wait 해제 → DB 집계로 응답 생성
client ◀── 201 / 207 / 500 ───┘
```

| 결과 | 응답 |
|---|---|
| 원천 전부 검증 테이블에 적재 | 201 |
| 일부만 적재 | 207 |
| 하나도 없음 / 잘못된 JSON 등 적재 실패 / 30초 안에 검증 완료 알림 없음 | 500 |

validate 앱처럼 검증 중 예외가 나면 알림을 보내지 않는다. 이때 NiFi 는 30초 뒤 500 으로 응답한다.

## 실행

```bash
docker compose up -d --build
docker logs -f npt-nifi-provisioner   # "flow started" 가 나오면 준비 완료 (NiFi 기동에 1~2분)
```

- NiFi UI: https://localhost:8443/nifi (admin / adminadmin1234)
- PostgreSQL: localhost:5432, db `public`, schema `hub`, hub / hub1234
- 스키마/트리거: `docker/postgres/init/01-schema.sql` (볼륨이 없어서 `down` 하면 데이터 초기화)
- NiFi 플로우: `docker/nifi-provisioner/provision.py` 가 REST API 로 생성하고, Groovy 스크립트는 `scripts/` 에 있다.
  이미 있으면 건너뛰고, 다시 만들려면 `docker compose run --rm -e NIFI_RECREATE=true nifi-provisioner`

## NiFi 에서 pg_notify 받기 (`scripts/listen-validate-done.groovy`)

NiFi 에는 LISTEN 프로세서가 없어서 ExecuteGroovyScript 를 입력 없는 소스 프로세서로 쓴다.

- 전용 JDBC 연결(Additional Classpath = PostgreSQL 드라이버 jar)로 `LISTEN` 하고, 실행마다 `getNotifications(1초)`
- 알림 1건 → FlowFile(`execution_id`) → Notify
- **Failure Strategy = rollback** 이어야 한다. `transfer to failure` 면 입력 FlowFile 이 없을 때 스크립트가 실행되지 않는다
- 동시 작업 1개, Execution = Primary Node (클러스터에서 알림 중복 방지)
- 연결이 끊기면 다음 실행 때 다시 연결한다. 끊겨 있던 동안의 알림은 사라지므로 그 요청은 Wait 만료로 500 이 된다

## 테스트

```bash
# 201
curl -i -X POST http://localhost:8081/ingest -H 'Content-Type: application/json' \
  -d '[{"user_id":"u1","user_name":"kim","email":"kim@test.com","amount":1000.5}]'

# 207
curl -i -X POST http://localhost:8081/ingest -H 'Content-Type: application/json' \
  -d '[{"user_id":"u1","user_name":"kim","email":"kim@test.com","amount":5},
       {"user_id":"u2","user_name":"lee","email":"bad-email","amount":-1}]'

# 500
curl -i -X POST http://localhost:8081/ingest -H 'Content-Type: application/json' \
  -d '{"user_name":"x","email":"x","amount":"abc"}'
```

검증 규칙(`RawRecordValidator`): user_id 필수·50자 이하, user_name 필수·100자 이하,
email 필수·형식, amount 필수·숫자·0 이상·numeric(15,2) 범위.
