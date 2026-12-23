package meepio.kaer.console;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.util.StreamUtils;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.server.ResponseStatusException;

/** 保留浏览器的同源 /api 入口，鉴权、发布和审计由配置中心处理。 */
@Controller
public class ConsoleApiProxy {
    private final String origin;

    private final EnterpriseLogin enterpriseLogin;

    public ConsoleApiProxy(@Value("${kaer.console.api-origin}") String origin, EnterpriseLogin enterpriseLogin) {
        this.enterpriseLogin = enterpriseLogin;
        this.origin = origin.replaceFirst("/+$", "");
    }

    /** 仅向预设后端发送请求，保留 Bearer 凭据和后端的 HTTP 状态及响应正文。 */
    @RequestMapping(value = "/api/**", method = {RequestMethod.GET, RequestMethod.POST})
    public void forward(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String path = request.getRequestURI().substring(request.getContextPath().length());
        String query = request.getQueryString();
        URL target = new URL(origin + path + (query == null ? "" : "?" + query));
        HttpURLConnection backend = (HttpURLConnection) target.openConnection();
        try {
            backend.setConnectTimeout(3000);
            backend.setReadTimeout(30000);
            backend.setInstanceFollowRedirects(false);
            backend.setRequestMethod(request.getMethod());
            String workspace = request.getHeader("X-Kaer-Scope");
            if (workspace != null) backend.setRequestProperty("X-Kaer-Scope",workspace);
            String token = enterpriseLogin.authorization(request);
            if (token != null) {
                backend.setRequestProperty("Authorization", token);
            }
            if ("POST".equals(request.getMethod())) {
                backend.setDoOutput(true);
                backend.setRequestProperty("Content-Type", "application/json");
                backend.setChunkedStreamingMode(8192);
                try (OutputStream body = backend.getOutputStream()) {
                    StreamUtils.copy(request.getInputStream(), body);
                }
            }
            int status = backend.getResponseCode();
            response.setStatus(status);
            response.setContentType(backend.getContentType());
            try (InputStream body = status >= 400 ? backend.getErrorStream() : backend.getInputStream()) {
                if (body != null) {
                    StreamUtils.copy(body, response.getOutputStream());
                }
            }
        } catch (IOException e) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "无法访问 Kaer Server", e);
        } finally {
            backend.disconnect();
        }
    }
}
