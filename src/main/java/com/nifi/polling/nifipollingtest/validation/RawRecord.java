package com.nifi.polling.nifipollingtest.validation;

/** hub.raw_table 한 행. 원천 값이라 모두 문자열이다. */
public record RawRecord(
        long id,
        long executionId,
        String userId,
        String userName,
        String email,
        String amount) {
}
