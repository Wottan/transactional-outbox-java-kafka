package io.github.wottan.outbox.inventory;

final class InventoryFailure extends RuntimeException {

    enum Code {
        INVALID_EVENT, EVENT_ID_COLLISION, DATABASE_PERMANENT, DATABASE_UNKNOWN,
        DATABASE_TRANSIENT, BUDGET_EXHAUSTED, OFFSET_COMMIT_FAILED, INTERRUPTED
    }

    private final Code code;

    InventoryFailure(Code code) {
        super(code.name());
        this.code = code;
    }

    Code code() {
        return code;
    }
}
