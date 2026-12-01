package com.nifi.polling.nifipollingtest.validation;

/** 실행 1건 검증 결과 (로그용). 응답 코드(201/207/500)는 NiFi 가 DB 를 보고 정한다. */
public record ValidationResult(long executionId, int total, int successCount, int failCount) {
}
