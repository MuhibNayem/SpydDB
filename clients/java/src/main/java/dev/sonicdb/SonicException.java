package dev.sonicdb;

/** A failed SonicDB request. No token or row value is ever part of the message. */
public final class SonicException extends RuntimeException {
    private final String code;
    private final int status;
    private final String requestId;
    private final Long queryId;

    public SonicException(
            String message, String code, int status, String requestId, Long queryId, Throwable cause) {
        super(message, cause);
        this.code = code;
        this.status = status;
        this.requestId = requestId;
        this.queryId = queryId;
    }

    public String code() {
        return code;
    }

    public int status() {
        return status;
    }

    public String requestId() {
        return requestId;
    }

    public Long queryId() {
        return queryId;
    }

    public boolean isAuthenticationFailure() {
        return status == 401 || "authentication_failed".equals(code);
    }

    public boolean isTimeout() {
        return "client_timeout".equals(code);
    }

    public boolean isRetryable() {
        return status == 409 || status == 429 || status == 503 || status >= 500;
    }

    @Override
    public String toString() {
        StringBuilder out = new StringBuilder("SonicException(").append(code);
        if (status != 0) {
            out.append(", status=").append(status);
        }
        if (requestId != null) {
            out.append(", request=").append(requestId);
        }
        if (queryId != null) {
            out.append(", query=").append(queryId);
        }
        return out.append("): ").append(getMessage()).toString();
    }
}
