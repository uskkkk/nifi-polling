"""
NiFi 2.x REST API 로 'nifi-polling-test' 프로세스 그룹을 만들고 시작한다. (표준 라이브러리만 사용)
disaster-axhub-pipeline 의 알림 계약(execution_id payload)을 따른다.

[요청 흐름]  POST 연결은 응답할 때까지 열려 있다
  HandleHttpRequest(:8081 /ingest, POST)
    -> ExecuteGroovyScript  수집 실행 생성 (data_collection_execution 01) → execution_id
    -> UpdateRecord         /excn_sn = ${execution_id}
    -> PutDatabaseRecord    hub.raw_table
    -> PutSQL               실행 상태 03  ... 트리거가 pg_notify('axhub_execution_loaded', execution_id)
    -> Wait                 signal = ${execution_id}  ... 검증 완료 알림을 기다림 (30초)
    -> ExecuteGroovyScript  DB 를 보고 201 / 207 / 500 응답 본문 생성
    -> HandleHttpResponse

[검증 완료 수신 흐름]  (검증 앱 pg_notify → NiFi)
  ExecuteGroovyScript  LISTEN axhub_validate_done → FlowFile(execution_id)
    -> Notify          signal = ${execution_id}

이미 같은 이름의 프로세스 그룹이 있으면 아무것도 하지 않는다. (다시 만들려면 NIFI_RECREATE=true)
"""
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

NIFI_URL = os.environ.get("NIFI_URL", "https://nifi:8443/nifi-api")
USERNAME = os.environ.get("NIFI_USERNAME", "admin")
PASSWORD = os.environ.get("NIFI_PASSWORD", "adminadmin1234")
DB_URL = os.environ.get("DB_URL", "jdbc:postgresql://postgres:5432/public")
DB_USER = os.environ.get("DB_USER", "hub")
DB_PASSWORD = os.environ.get("DB_PASSWORD", "hub1234")
RECREATE = os.environ.get("NIFI_RECREATE", "false").lower() == "true"

PG_NAME = "nifi-polling-test"
INGEST_PORT = "8081"
WAIT_TIMEOUT = "30 sec"
VALIDATE_DONE_CHANNEL = "axhub_validate_done"
DRIVER_JAR = "/opt/nifi/drivers/postgresql.jar"
SCRIPT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts")

RAW_SCHEMA = json.dumps({
    "type": "record",
    "name": "raw_record",
    "fields": [{"name": f, "type": ["null", "string"], "default": None}
               for f in ("excn_sn", "user_id", "user_name", "email", "amount")],
})

SSL_CTX = ssl._create_unverified_context()  # NiFi 기본 자체서명 인증서
TOKEN = None


def script(name):
    with open(os.path.join(SCRIPT_DIR, name), encoding="utf-8") as f:
        return f.read()


def call(method, path, body=None, form=None, auth=True):
    headers = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    elif form is not None:
        data = urllib.parse.urlencode(form).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    if auth:
        headers["Authorization"] = "Bearer " + TOKEN
    req = urllib.request.Request(NIFI_URL + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, context=SSL_CTX, timeout=30) as res:
            raw = res.read().decode()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{method} {path} -> {e.code}: {e.read().decode()}") from None
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return raw


def login():
    global TOKEN
    for attempt in range(1, 121):
        try:
            TOKEN = call("POST", "/access/token", form={"username": USERNAME, "password": PASSWORD}, auth=False)
            call("GET", "/flow/about")
            print("NiFi is up, logged in")
            return
        except Exception as e:  # NiFi 기동 중
            print(f"waiting for NiFi ({attempt}) ... {str(e)[:80]}")
            time.sleep(5)
    sys.exit("NiFi did not become ready")


def check_properties(entity, props):
    """오타 방지: 정의되지 않은 (동적 프로퍼티가 아닌) 속성 이름이면 실패시킨다."""
    component = entity["component"]
    # 컨트롤러 서비스는 component.descriptors, 프로세서는 component.config.descriptors
    descriptors = component.get("descriptors") or component.get("config", {}).get("descriptors", {})
    known = set(descriptors.keys())
    unknown = [k for k in props if k not in known]
    if unknown:
        raise RuntimeError(f"{entity['component']['name']}: unknown properties {unknown}")


# ---------------------------------------------------------------- controller services
def create_service(pg_id, ctype, name, props):
    entity = call("POST", f"/process-groups/{pg_id}/controller-services", {
        "revision": {"version": 0},
        "component": {"type": ctype, "name": name},
    })
    check_properties(entity, props)
    entity = call("PUT", f"/controller-services/{entity['id']}", {
        "revision": entity["revision"],
        "component": {"id": entity["id"], "properties": props},
    })
    print(f"  service  {name}")
    return entity["id"]


def enable_service(sid):
    entity = call("GET", f"/controller-services/{sid}")
    call("PUT", f"/controller-services/{sid}/run-status", {"revision": entity["revision"], "state": "ENABLED"})
    for _ in range(60):
        entity = call("GET", f"/controller-services/{sid}")
        if entity["component"]["state"] == "ENABLED":
            return
        time.sleep(1)
    raise RuntimeError(f"service {entity['component']['name']} not enabled: "
                       f"{entity['component'].get('validationErrors')}")


# ---------------------------------------------------------------- processors
def create_processor(pg_id, ptype, name, x, y, props=None, dynamic=None, period=None, extra=None):
    entity = call("POST", f"/process-groups/{pg_id}/processors", {
        "revision": {"version": 0},
        "component": {"type": ptype, "name": name, "position": {"x": x, "y": y}},
    })
    props = props or {}
    check_properties(entity, props)
    config = {"properties": {**props, **(dynamic or {})}, **(extra or {})}
    if period:
        config["schedulingPeriod"] = period
    call("PUT", f"/processors/{entity['id']}", {
        "revision": entity["revision"],
        "component": {"id": entity["id"], "config": config},
    })
    print(f"  processor {name}")
    return entity["id"]


def connect(pg_id, src, dst, relationships):
    call("POST", f"/process-groups/{pg_id}/connections", {
        "revision": {"version": 0},
        "component": {
            "source": {"id": src, "groupId": pg_id, "type": "PROCESSOR"},
            "destination": {"id": dst, "groupId": pg_id, "type": "PROCESSOR"},
            "selectedRelationships": relationships,
        },
    })


def auto_terminate_unconnected(pg_id, processor_ids):
    connections = call("GET", f"/process-groups/{pg_id}/connections")["connections"]
    used = {}
    for c in connections:
        comp = c["component"]
        used.setdefault(comp["source"]["id"], set()).update(comp["selectedRelationships"])
    for pid in processor_ids:
        entity = call("GET", f"/processors/{pid}")
        rels = [r["name"] for r in entity["component"]["relationships"]]
        terminate = [r for r in rels if r not in used.get(pid, set())]
        call("PUT", f"/processors/{pid}", {
            "revision": entity["revision"],
            "component": {"id": pid, "config": {"autoTerminatedRelationships": terminate}},
        })


def build_flow(root_id):
    pg = call("POST", f"/process-groups/{root_id}/process-groups", {
        "revision": {"version": 0},
        "component": {"name": PG_NAME, "position": {"x": 0, "y": 0}},
    })
    pg_id = pg["id"]
    print(f"created process group {PG_NAME} ({pg_id})")

    # --- controller services
    ctx_map = create_service(pg_id, "org.apache.nifi.http.StandardHttpContextMap", "HttpContextMap", {
        "Request Expiration": "1 min",
    })
    # 원천 값은 검증 전이므로 타입 추론 없이 모두 문자열로 읽는다. (숫자/문자 혼합 입력도 그대로 적재)
    reader = create_service(pg_id, "org.apache.nifi.json.JsonTreeReader", "JsonTreeReader", {
        "Schema Access Strategy": "schema-text-property",
        "Schema Text": RAW_SCHEMA,
    })
    writer = create_service(pg_id, "org.apache.nifi.json.JsonRecordSetWriter", "JsonRecordSetWriter", {})
    dbcp = create_service(pg_id, "org.apache.nifi.dbcp.DBCPConnectionPool", "PostgresPool", {
        "Database Connection URL": DB_URL,
        "Database Driver Class Name": "org.postgresql.Driver",
        "Database Driver Locations": DRIVER_JAR,
        "Database User": DB_USER,
        "Password": DB_PASSWORD,
        "Validation Query": "SELECT 1",
    })
    cache_server = create_service(pg_id, "org.apache.nifi.distributed.cache.server.map.MapCacheServer",
                                  "WaitNotifyCacheServer", {"Port": "4557"})
    cache_client = create_service(pg_id, "org.apache.nifi.distributed.cache.client.MapCacheClientService",
                                  "WaitNotifyCacheClient", {"Server Hostname": "localhost", "Server Port": "4557"})
    for sid in (ctx_map, reader, writer, dbcp, cache_server, cache_client):
        enable_service(sid)
    print("controller services enabled")

    std = "org.apache.nifi.processors.standard."
    groovy = "org.apache.nifi.processors.groovyx.ExecuteGroovyScript"
    update_attr = "org.apache.nifi.processors.attributes.UpdateAttribute"
    error_body = '{"executionId":${execution_id:replaceEmpty("null")},"status":500,"message":"%s"}'

    # --- 요청 흐름
    req = create_processor(pg_id, std + "HandleHttpRequest", "Receive POST /ingest", 0, 0, {
        "Listening Port": INGEST_PORT,
        "HTTP Context Map": ctx_map,
        "Allowed Paths": "/ingest",
        "Allow GET": "false", "Allow PUT": "false", "Allow DELETE": "false",
    })
    create_exec = create_processor(pg_id, groovy, "Create execution", 0, 150, {
        "Script Body": script("create-execution.groovy"),
        "Failure Strategy": "transfer to failure",
    }, dynamic={"SQL.db": dbcp})
    add_excn = create_processor(pg_id, std + "UpdateRecord", "Add excn_sn", 0, 300, {
        "Record Reader": reader,
        "Record Writer": writer,
        "Replacement Value Strategy": "literal-value",
    }, dynamic={"/excn_sn": "${execution_id}"})
    put_raw = create_processor(pg_id, std + "PutDatabaseRecord", "Insert hub.raw_table", 0, 450, {
        "Record Reader": reader,
        "Database Type": "PostgreSQL",
        "Statement Type": "INSERT",
        "Database Connection Pooling Service": dbcp,
        "Schema Name": "hub",
        "Table Name": "raw_table",
        "Unmatched Field Behavior": "Ignore Unmatched Fields",
        "Unmatched Column Behavior": "Ignore Unmatched Columns",
    })
    loaded = create_processor(pg_id, std + "PutSQL", "Execution status 03", 0, 600, {
        "JDBC Connection Pool": dbcp,
        "SQL Statement": "UPDATE hub.data_collection_execution SET execution_status = '03', finished_at = now()"
                         " WHERE execution_id = ${execution_id}",
        "Support Fragmented Transactions": "false",
        "Batch Size": "1",
    })
    wait = create_processor(pg_id, std + "Wait", "Wait axhub_validate_done", 0, 750, {
        "Release Signal Identifier": "${execution_id}",
        "Distributed Cache Service": cache_client,
        "Expiration Duration": WAIT_TIMEOUT,
    }, period="100 millis")
    build_resp = create_processor(pg_id, groovy, "Build response", 0, 900, {
        "Script Body": script("build-response.groovy"),
        "Failure Strategy": "transfer to failure",
    }, dynamic={"SQL.db": dbcp})
    resp = create_processor(pg_id, std + "HandleHttpResponse", "Respond to client", 0, 1200, {
        "HTTP Status Code": "${result.status}",
        "HTTP Context Map": ctx_map,
    }, dynamic={"Content-Type": "application/json"})

    # --- 오류 경로: 상태 05 기록 → 500 본문
    exec_failed = create_processor(pg_id, std + "PutSQL", "Execution status 05", 500, 450, {
        "JDBC Connection Pool": dbcp,
        "SQL Statement": "UPDATE hub.data_collection_execution SET execution_status = '05', finished_at = now()"
                         " WHERE execution_id = ${execution_id}",
        "Support Fragmented Transactions": "false",
        "Batch Size": "1",
    })
    load_failed = create_processor(pg_id, update_attr, "Result = load failed", 500, 600, dynamic={
        "result.status": "500",
        "result.body": error_body % "raw load failed",
    })
    timed_out = create_processor(pg_id, update_attr, "Result = timeout", 500, 900, dynamic={
        "result.status": "500",
        "result.body": error_body % "validation result timeout",
    })
    error_resp_body = create_processor(pg_id, std + "ReplaceText", "Body = error", 500, 1050, {
        "Replacement Strategy": "Always Replace",
        "Replacement Value": "${result.body}",
        "Evaluation Mode": "Entire text",
    })

    # --- 검증 완료 수신 흐름
    listen = create_processor(pg_id, groovy, "LISTEN axhub_validate_done", 1000, 600, {
        "Script Body": script("listen-validate-done.groovy"),
        "Additional Classpath": DRIVER_JAR,
        "Failure Strategy": "rollback",  # 입력 없는 소스 프로세서는 rollback 이어야 스크립트가 실행됨
    }, dynamic={
        "db.url": DB_URL,
        "db.user": DB_USER,
        "db.password": DB_PASSWORD,
        "channel": VALIDATE_DONE_CHANNEL,
        "poll.millis": "1000",
    }, period="0 sec", extra={"concurrentlySchedulableTaskCount": 1, "executionNode": "PRIMARY"})
    notify = create_processor(pg_id, std + "Notify", "Notify waiting request", 1000, 750, {
        "Release Signal Identifier": "${execution_id}",
        "Distributed Cache Service": cache_client,
    })

    connect(pg_id, req, create_exec, ["success"])
    connect(pg_id, create_exec, add_excn, ["success"])
    connect(pg_id, create_exec, load_failed, ["failure"])
    connect(pg_id, add_excn, put_raw, ["success"])
    connect(pg_id, add_excn, exec_failed, ["failure"])
    connect(pg_id, put_raw, loaded, ["success"])
    connect(pg_id, put_raw, exec_failed, ["failure", "retry"])
    connect(pg_id, loaded, wait, ["success"])
    connect(pg_id, loaded, exec_failed, ["failure", "retry"])
    connect(pg_id, exec_failed, load_failed, ["success", "failure", "retry"])
    connect(pg_id, wait, wait, ["wait"])
    connect(pg_id, wait, build_resp, ["success"])
    connect(pg_id, wait, timed_out, ["expired", "failure"])
    connect(pg_id, build_resp, resp, ["success"])
    connect(pg_id, build_resp, timed_out, ["failure"])
    connect(pg_id, load_failed, error_resp_body, ["success"])
    connect(pg_id, timed_out, error_resp_body, ["success"])
    connect(pg_id, error_resp_body, resp, ["success"])
    connect(pg_id, listen, notify, ["success"])

    processors = [req, create_exec, add_excn, put_raw, loaded, wait, build_resp, resp,
                  exec_failed, load_failed, timed_out, error_resp_body, listen, notify]
    auto_terminate_unconnected(pg_id, processors)

    for pid in processors:
        entity = call("GET", f"/processors/{pid}")
        errors = entity["component"].get("validationErrors")
        if errors:
            raise RuntimeError(f"{entity['component']['name']} invalid: {errors}")

    call("PUT", f"/flow/process-groups/{pg_id}", {"id": pg_id, "state": "RUNNING"})
    print("flow started")


def delete_group(pg):
    pg_id = pg["id"]
    call("PUT", f"/flow/process-groups/{pg_id}", {"id": pg_id, "state": "STOPPED"})
    call("PUT", f"/flow/process-groups/{pg_id}/controller-services", {"id": pg_id, "state": "DISABLED"})
    time.sleep(3)
    for conn in call("GET", f"/process-groups/{pg_id}/connections")["connections"]:
        call("POST", f"/flowfile-queues/{conn['id']}/drop-requests")
    time.sleep(2)
    entity = call("GET", f"/process-groups/{pg_id}")
    call("DELETE", f"/process-groups/{pg_id}?version={entity['revision']['version']}")
    print(f"deleted existing process group {PG_NAME}")


def main():
    login()
    root_id = call("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    groups = call("GET", f"/process-groups/{root_id}/process-groups")["processGroups"]
    existing = next((g for g in groups if g["component"]["name"] == PG_NAME), None)
    if existing:
        if not RECREATE:
            print(f"process group {PG_NAME} already exists, nothing to do")
            return
        delete_group(existing)
    build_flow(root_id)


if __name__ == "__main__":
    main()
