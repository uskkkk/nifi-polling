// 검증 앱의 완료 알림 수신: LISTEN axhub_validate_done (payload = execution_id)
// 입력 없는 소스 프로세서. 알림 1건마다 FlowFile(execution_id 속성)을 만들어 Notify 로 보낸다.
//
// - LISTEN 은 연결 하나를 계속 붙잡고 있어야 해서 DBCP 풀이 아니라 전용 JDBC 연결을 쓴다.
//   (Additional Classpath 에 PostgreSQL 드라이버 jar)
// - 연결은 Holder 에 두고 onTrigger 사이에 재사용, 끊기면 다음 실행 때 다시 연결한다.
// - 동적 속성: db.url, db.user, db.password, channel, poll.millis
// - 동시 작업 1개, 클러스터라면 Primary Node 에서만 실행할 것 (알림이 노드마다 중복되지 않도록)
// - Failure Strategy 는 rollback 이어야 한다. 'transfer to failure' 면 입력 FlowFile 이 없을 때
//   스크립트를 아예 실행하지 않는다 (입력 없는 소스 프로세서라서).
import java.sql.Connection
import org.apache.nifi.processor.ProcessContext

class Holder {
    static Connection conn

    static void close() {
        try { conn?.close() } catch (ignored) {}
        conn = null
    }
}

// 프로세서 정지 시 ExecuteGroovyScript 가 부르는 훅 (static 이어야 함)
static void onStop(ProcessContext context) {
    Holder.close()
}

def closeConnection() {
    Holder.close()
}

def channel = context.getProperty('channel').value ?: 'axhub_validate_done'
def pollMillis = (context.getProperty('poll.millis').value ?: '1000') as int

if (!(channel ==~ /[a-z_][a-z0-9_]*/)) {
    log.error("채널 이름은 소문자·숫자·_ 만: ${channel}")
    context.yield()
    return
}

try {
    if (Holder.conn == null || Holder.conn.isClosed()) {
        def props = new Properties()
        props.setProperty('user', context.getProperty('db.user').value)
        props.setProperty('password', context.getProperty('db.password').value)
        Holder.conn = new org.postgresql.Driver().connect(context.getProperty('db.url').value, props)
        Holder.conn.createStatement().withCloseable { it.execute("LISTEN ${channel}") }
        log.info("LISTEN ${channel} 시작")
    }

    def notes = Holder.conn.unwrap(org.postgresql.PGConnection).getNotifications(pollMillis)
    if (!notes) return

    notes.each { n ->
        def id = n.parameter?.trim()
        if (!(id ==~ /\d+/)) {
            log.warn("실행 ID 가 아닌 알림 무시: ${n.parameter}")
            return
        }
        def ff = session.create()
        ff = session.putAllAttributes(ff, [
            'execution_id': id,
            'pg.channel'  : n.name,
        ])
        session.transfer(ff, REL_SUCCESS)
    }
    log.debug("${channel} 알림 ${notes.length}건")
} catch (Exception e) {
    log.warn("LISTEN ${channel} 연결 오류, 다시 연결함: ${e.message}")
    closeConnection()
    context.yield()
}
