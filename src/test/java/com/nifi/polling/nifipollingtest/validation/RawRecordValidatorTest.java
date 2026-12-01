package com.nifi.polling.nifipollingtest.validation;

import static org.assertj.core.api.Assertions.assertThat;


import org.junit.jupiter.api.Test;


class RawRecordValidatorTest {

    private final RawRecordValidator validator = new RawRecordValidator();

    @Test
    void validRecordPasses() {
        assertThat(validator.validate(record("u1", "kim", "kim@test.com", "1000.50"))).isEmpty();
    }

    @Test
    void invalidRecordReportsEveryViolation() {
        assertThat(validator.validate(record(null, " ", "not-an-email", "-1")))
                .containsExactly("user_id is required", "user_name is required", "email is invalid",
                        "amount must be >= 0");
        assertThat(validator.validate(record("u1", "kim", "kim@test.com", "abc")))
                .containsExactly("amount is not a number");
        assertThat(validator.validate(record("u1", "kim", "kim@test.com", "1.234")))
                .containsExactly("amount out of range (numeric(15,2))");
    }

    private static RawRecord record(String userId, String userName, String email, String amount) {
        return new RawRecord(1L, 1L, userId, userName, email, amount);
    }
}
