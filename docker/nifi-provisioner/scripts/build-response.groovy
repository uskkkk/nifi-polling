// 검증 완료 알림을 받은 뒤(Wait success) DB 를 보고 응답 코드·본문을 만든다.
//   전부 검증 테이블에 들어감 → 201 / 일부 → 207 / 하나도 없음 → 500
// 동적 속성 SQL.db = DBCP 서비스
import groovy.json.JsonOutput

def ff = session.get()
if (!ff) return

def id = ff.getAttribute('execution_id') as Long
try {
    def total = SQL.db.firstRow('SELECT count(*) AS n FROM hub.raw_table WHERE excn_sn = ?', [id]).n as int
    def success = SQL.db.firstRow('SELECT count(*) AS n FROM hub.vldt_table WHERE excn_sn = ?', [id]).n as int
    def errors = SQL.db.rows('''
        SELECT id, error_msg
          FROM hub.raw_table
         WHERE excn_sn = ? AND proc_status <> 'SUCCESS'
         ORDER BY id
         LIMIT 100
    ''', [id]).collect { [rawId: it.id, reason: it.error_msg] }

    def status = total > 0 && success == total ? 201 : success > 0 ? 207 : 500
    def message = status == 201 ? 'all records validated'
            : status == 207 ? 'partially validated'
            : 'all records failed validation'

    def body = JsonOutput.toJson([
        executionId : id,
        status      : status,
        message     : message,
        total       : total,
        successCount: success,
        failCount   : total - success,
        errors      : errors,
    ])
    ff = session.write(ff, { out -> out.write(body.getBytes('UTF-8')) } as org.apache.nifi.processor.io.OutputStreamCallback)
    ff = session.putAttribute(ff, 'result.status', status as String)
    session.transfer(ff, REL_SUCCESS)
} catch (Exception e) {
    log.error("검증 결과 조회 실패 execution_id=${id}", e)
    ff = session.putAttribute(ff, 'error_message', (e.message ?: e.class.simpleName).take(500))
    session.transfer(ff, REL_FAILURE)
}
