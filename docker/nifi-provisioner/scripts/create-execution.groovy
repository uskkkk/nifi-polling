// 요청 1건 = 수집 실행 1건. execution_status 01(수집 중)로 만들고 execution_id 속성을 붙인다.
// 동적 속성 SQL.db = DBCP 서비스 → groovy.sql.Sql (스크립트가 끝나면 커밋)
def ff = session.get()
if (!ff) return

try {
    def row = SQL.db.firstRow('''
        INSERT INTO hub.data_collection_execution (execution_status, started_at)
        VALUES ('01', now())
        RETURNING execution_id
    ''')
    ff = session.putAttribute(ff, 'execution_id', row.execution_id as String)
    session.transfer(ff, REL_SUCCESS)
} catch (Exception e) {
    log.error('수집 실행 생성 실패', e)
    ff = session.putAttribute(ff, 'error_message', (e.message ?: e.class.simpleName).take(500))
    session.transfer(ff, REL_FAILURE)
}
