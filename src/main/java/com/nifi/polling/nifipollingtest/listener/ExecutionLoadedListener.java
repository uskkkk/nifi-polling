package com.nifi.polling.nifipollingtest.listener;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import javax.sql.DataSource;

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.nifi.polling.nifipollingtest.config.AppProperties;
import com.nifi.polling.nifipollingtest.validation.ValidationService;

/**
 * 원천 적재 완료 알림(pg_notify 'axhub_execution_loaded', payload = execution_id)을 LISTEN 한다.
 * 알림이 오면 실행을 검증한다. 검증 완료 알림(axhub_validate_done)은 ValidationService 가 보낸다.
 * (재)연결 직후에는 놓쳤을 수 있는 실행(03/04 인데 READY 행이 남은 것)도 한 번 처리한다.
 */
@Component
public class ExecutionLoadedListener implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ExecutionLoadedListener.class);

    private final DataSource dataSource;
    private final ValidationService validationService;
    private final AppProperties props;
    private final ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<Long> inFlight = ConcurrentHashMap.newKeySet();

    private volatile boolean running;
    private Thread listenerThread;

    public ExecutionLoadedListener(DataSource dataSource, ValidationService validationService, AppProperties props) {
        this.dataSource = dataSource;
        this.validationService = validationService;
        this.props = props;
    }

    @Override
    public void start() {
        running = true;
        // 웹 서버가 없는 앱이라 이 스레드가 non-daemon 이어야 JVM 이 종료되지 않는다.
        listenerThread = Thread.ofPlatform().name("pg-listener").start(this::listenLoop);
    }

    @Override
    public void stop() {
        running = false;
        if (listenerThread != null) {
            listenerThread.interrupt();
        }
        workers.close();
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void listenLoop() {
        String channel = props.listenChannel();
        int timeoutMillis = (int) props.listenTimeout().toMillis();

        while (running) {
            try (Connection conn = dataSource.getConnection()) {
                PGConnection pgConn = conn.unwrap(PGConnection.class);
                try (Statement st = conn.createStatement()) {
                    st.execute("LISTEN " + channel);
                }
                log.info("listening on channel '{}'", channel);
                recoverPendingExecutions();

                while (running) {
                    PGNotification[] notifications = pgConn.getNotifications(timeoutMillis);
                    if (notifications == null) {
                        continue;
                    }
                    for (PGNotification n : notifications) {
                        log.info("notification received: channel={}, executionId={}", n.getName(), n.getParameter());
                        onNotification(n.getParameter());
                    }
                }
            } catch (SQLException e) {
                if (!running) {
                    break;
                }
                log.warn("LISTEN connection lost ({}), reconnecting in {}", e.getMessage(), props.reconnectDelay());
                sleep(props.reconnectDelay().toMillis());
            }
        }
        log.info("listener stopped");
    }

    private void onNotification(String payload) {
        try {
            dispatch(Long.parseLong(payload.trim()));
        } catch (NumberFormatException e) {
            log.warn("ignore notification that is not an execution id: {}", payload);
        }
    }

    private void recoverPendingExecutions() {
        for (Long executionId : validationService.findPendingExecutionIds()) {
            log.info("recovering pending execution {}", executionId);
            dispatch(executionId);
        }
    }

    private void dispatch(long executionId) {
        if (!inFlight.add(executionId)) {
            return;
        }
        workers.submit(() -> {
            try {
                validationService.process(executionId);
            } catch (RuntimeException e) {
                log.error("execution {} handling failed", executionId, e);
            } finally {
                inFlight.remove(executionId);
            }
        });
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
