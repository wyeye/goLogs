package cn.wyeye.golog.examples.gateway;

import org.springframework.http.HttpStatus;

/**
 * The downstream inventory call failed; mapped to HTTP 502 by
 * {@link OrderController#handleFailure}.
 */
public class OrderFailedException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /**
     * @param message what failed
     * @param cause   the original failure (kept for the error stack)
     */
    public OrderFailedException(String message, Throwable cause) {
        super(message, cause);
    }

    /** @return the HTTP status the gateway answers with */
    public HttpStatus status() {
        return HttpStatus.BAD_GATEWAY;
    }
}
