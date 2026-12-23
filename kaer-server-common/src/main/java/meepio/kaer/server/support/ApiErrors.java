package meepio.kaer.server.support;

import java.util.LinkedHashMap;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.server.ResponseStatusException;

/**
 * 管理接口统一错误响应。
 *
 * <p>业务校验使用 ResponseStatusException 携带面向用户的受控提示，原样返回给控制台。
 * 数据库、序列化和未预期异常只记录日志，响应中不暴露 SQL、类名或堆栈细节。</p>
 */
@RestControllerAdvice
public class ApiErrors {
    /** 服务端内部错误日志。 */
    private static final Logger LOG = LoggerFactory.getLogger(ApiErrors.class);

    /** 业务异常保留状态码和受控原因；5xx 且没有原因时使用通用提示。 */
    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Map<String,Object>> business(ResponseStatusException error, HttpServletRequest request) {
        HttpStatus status = error.getStatus();
        String reason = error.getReason();
        if (reason == null || reason.trim().isEmpty()) {
            reason = status.is5xxServerError() ? "服务暂时不可用" : status.getReasonPhrase();
        }
        return body(status, code(status), reason);
    }

    /** 请求体格式、参数类型和必填项缺失统一返回 400，不回显 Jackson 内部路径。 */
    @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class,
            MethodArgumentTypeMismatchException.class, MissingRequestHeaderException.class,
            MissingServletRequestParameterException.class})
    public ResponseEntity<Map<String,Object>> invalidRequest(Exception error) {
        LOG.warn("Rejected invalid request: {}", error.getClass().getSimpleName());
        return body(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", "请求参数不合法");
    }

    /** 不支持的 HTTP 方法保持 405，不把框架内部提示返回给调用方。 */
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<Map<String,Object>> methodNotAllowed() {
        return body(HttpStatus.METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED", "请求方法不支持");
    }

    /** 数据库异常统一脱敏，只保留日志用于排查。 */
    @ExceptionHandler(DataAccessException.class)
    public ResponseEntity<Map<String,Object>> storage(DataAccessException error, HttpServletRequest request) {
        LOG.error("Storage failure on {} {}", request.getMethod(), request.getRequestURI(), error);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "STORAGE_ERROR", "数据访问失败，请稍后重试");
    }

    /** 其余异常记录完整堆栈，对外只返回通用 500。 */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String,Object>> unexpected(Exception error, HttpServletRequest request) {
        LOG.error("Unhandled error on {} {}", request.getMethod(), request.getRequestURI(), error);
        return body(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", "服务内部错误");
    }

    /** 构造控制台可读且不暴露内部细节的错误响应体。 */
    private static ResponseEntity<Map<String,Object>> body(HttpStatus status, String code, String message) {
        Map<String,Object> payload = new LinkedHashMap<>();
        payload.put("code", code);
        payload.put("message", message);
        return ResponseEntity.status(status).body(payload);
    }

    /** 把 HTTP 状态转成稳定的错误码，便于控制台和调用方判断。 */
    private static String code(HttpStatus status) {
        switch (status) {
            case BAD_REQUEST: return "BAD_REQUEST";
            case UNAUTHORIZED: return "UNAUTHORIZED";
            case FORBIDDEN: return "FORBIDDEN";
            case NOT_FOUND: return "NOT_FOUND";
            case CONFLICT: return "CONFLICT";
            case BAD_GATEWAY: return "BAD_GATEWAY";
            default: return status.is5xxServerError() ? "INTERNAL_ERROR" : status.name();
        }
    }
}
