package com.example.quota;

/** A push that would take a tenant past its quota for the day: nothing of it is written. */
public final class QuotaExceededException extends RuntimeException {

    private final String tenant;

    QuotaExceededException(String topic, String tenant, long perDay) {
        super("Tenant " + tenant + " has pushed its " + perDay + " tasks to " + topic + " for today");
        this.tenant = tenant;
    }

    public String tenant() {
        return tenant;
    }
}
