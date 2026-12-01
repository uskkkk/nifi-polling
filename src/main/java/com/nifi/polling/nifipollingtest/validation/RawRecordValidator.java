package com.nifi.polling.nifipollingtest.validation;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import org.springframework.stereotype.Component;

/** 원천 행 검증 규칙. 위반 사유 목록을 돌려주며, 비어 있으면 통과. */
@Component
public class RawRecordValidator {

    private static final Pattern EMAIL = Pattern.compile("^[\\w.+-]+@[\\w-]+(\\.[\\w-]+)+$");
    private static final BigDecimal MAX_AMOUNT = new BigDecimal("9999999999999.99");

    public List<String> validate(RawRecord r) {
        List<String> errors = new ArrayList<>();

        if (isBlank(r.userId())) {
            errors.add("user_id is required");
        } else if (r.userId().length() > 50) {
            errors.add("user_id exceeds 50 chars");
        }

        if (isBlank(r.userName())) {
            errors.add("user_name is required");
        } else if (r.userName().length() > 100) {
            errors.add("user_name exceeds 100 chars");
        }

        if (isBlank(r.email())) {
            errors.add("email is required");
        } else if (r.email().length() > 200 || !EMAIL.matcher(r.email()).matches()) {
            errors.add("email is invalid");
        }

        if (isBlank(r.amount())) {
            errors.add("amount is required");
        } else {
            BigDecimal amount = parseAmount(r.amount());
            if (amount == null) {
                errors.add("amount is not a number");
            } else if (amount.signum() < 0) {
                errors.add("amount must be >= 0");
            } else if (amount.compareTo(MAX_AMOUNT) > 0 || amount.scale() > 2) {
                errors.add("amount out of range (numeric(15,2))");
            }
        }

        return errors;
    }

    static BigDecimal parseAmount(String value) {
        try {
            return new BigDecimal(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
