package com.nifi.polling.nifipollingtest.validation;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import com.nifi.polling.nifipollingtest.config.AppProperties;

/**
 * 실행(execution_id) 1건의 원천 데이터를 검증해서 검증(vldt_table) 테이블로 옮긴다.
 * 끝나면 같은 트랜잭션에서 pg_notify(done-channel, execution_id) 를 보낸다.
 * NOTIFY 는 커밋 시점에 전달되므로 NiFi 는 커밋된 결과만 보게 된다.
 * (disaster-axhub-pipeline validate 앱처럼 처리 중 예외가 나면 알림을 보내지 않는다.)
 */
@Service
public class ValidationService {

    private static final Logger log = LoggerFactory.getLogger(ValidationService.class);

    private static final String SELECT_LOADED = """
            SELECT 1 FROM hub.data_collection_execution
             WHERE execution_id = ? AND execution_status IN ('03', '04')
            """;

    private static final String SELECT_READY = """
            SELECT id, excn_sn, user_id, user_name, email, amount
              FROM hub.raw_table
             WHERE excn_sn = ? AND proc_status = 'READY'
             ORDER BY id
               FOR UPDATE SKIP LOCKED
            """;

    private static final String INSERT_VLDT = """
            INSERT INTO hub.vldt_table (raw_id, excn_sn, user_id, user_name, email, amount)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (raw_id) DO NOTHING
            """;

    private static final String UPDATE_RAW_STATUS = """
            UPDATE hub.raw_table
               SET proc_status = ?, error_msg = ?, updated_at = now()
             WHERE id = ?
            """;

    private static final String MARK_EXECUTION_ERROR = """
            UPDATE hub.raw_table
               SET proc_status = 'ERROR', error_msg = ?, updated_at = now()
             WHERE excn_sn = ? AND proc_status = 'READY'
            """;

    private static final String SELECT_PENDING = """
            SELECT DISTINCT r.excn_sn
              FROM hub.raw_table r
              JOIN hub.data_collection_execution e ON e.execution_id = r.excn_sn
             WHERE r.proc_status = 'READY' AND e.execution_status IN ('03', '04')
            """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate tx;
    private final RawRecordValidator validator;
    private final AppProperties props;

    public ValidationService(JdbcTemplate jdbc, TransactionTemplate tx, RawRecordValidator validator,
            AppProperties props) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.validator = validator;
        this.props = props;
    }

    /** 실행을 검증한다. 적재 완료(03/04)가 아니거나 처리할 READY 행이 없으면 empty (알림도 없음). */
    public Optional<ValidationResult> process(long executionId) {
        try {
            return Optional.ofNullable(tx.execute(status -> validateExecution(executionId)));
        } catch (RuntimeException e) {
            log.error("execution {} validation failed", executionId, e);
            markExecutionError(executionId, e);
            return Optional.empty();
        }
    }

    public List<Long> findPendingExecutionIds() {
        return jdbc.queryForList(SELECT_PENDING, Long.class);
    }

    private ValidationResult validateExecution(long executionId) {
        if (jdbc.queryForList(SELECT_LOADED, Integer.class, executionId).isEmpty()) {
            log.info("execution {} is not loaded (03/04), skip", executionId);
            return null;
        }

        List<RawRecord> rows = jdbc.query(SELECT_READY, (rs, i) -> new RawRecord(
                rs.getLong("id"),
                rs.getLong("excn_sn"),
                rs.getString("user_id"),
                rs.getString("user_name"),
                rs.getString("email"),
                rs.getString("amount")), executionId);

        if (rows.isEmpty()) {
            log.debug("execution {} has no READY rows, skip", executionId);
            return null;
        }

        List<Object[]> vldtRows = new ArrayList<>();
        List<Object[]> statusRows = new ArrayList<>();

        for (RawRecord r : rows) {
            List<String> violations = validator.validate(r);
            if (violations.isEmpty()) {
                BigDecimal amount = RawRecordValidator.parseAmount(r.amount());
                vldtRows.add(new Object[] {
                        r.id(), r.executionId(), r.userId().trim(), r.userName().trim(), r.email().trim(), amount });
                statusRows.add(new Object[] { "SUCCESS", null, r.id() });
            } else {
                statusRows.add(new Object[] { "FAIL", String.join(", ", violations), r.id() });
            }
        }

        if (!vldtRows.isEmpty()) {
            jdbc.batchUpdate(INSERT_VLDT, vldtRows);
        }
        jdbc.batchUpdate(UPDATE_RAW_STATUS, statusRows);
        jdbc.queryForList("SELECT pg_notify(?, ?)", props.doneChannel(), Long.toString(executionId));

        ValidationResult result = new ValidationResult(
                executionId, rows.size(), vldtRows.size(), rows.size() - vldtRows.size());
        log.info("execution {} validated: total={}, success={}, fail={} -> notify {}",
                executionId, result.total(), result.successCount(), result.failCount(), props.doneChannel());
        return result;
    }

    private void markExecutionError(long executionId, Exception cause) {
        try {
            String msg = String.valueOf(cause.getMessage());
            jdbc.update(MARK_EXECUTION_ERROR, msg.length() > 1000 ? msg.substring(0, 1000) : msg, executionId);
        } catch (RuntimeException e) {
            log.warn("could not mark execution {} as ERROR", executionId, e);
        }
    }
}
