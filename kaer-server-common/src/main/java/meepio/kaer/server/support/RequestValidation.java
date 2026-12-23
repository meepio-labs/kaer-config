package meepio.kaer.server.support;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** 管理与分发入口共用的输入检查。 */
public final class RequestValidation {
    private RequestValidation() { }
    /** 校验失败时用给定原因返回 HTTP 400。 */
    public static void check(boolean valid, String message) {
        if (!valid) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, message);
    }
    /** 限制请求号、配置集等标识的字符与长度。 */
    public static void name(String value) {
        check(value != null && value.matches("[a-zA-Z0-9_.-]{1,128}"), "invalid identifier");
    }
}
