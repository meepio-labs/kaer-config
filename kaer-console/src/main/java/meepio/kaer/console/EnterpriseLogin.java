package meepio.kaer.console;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import javax.servlet.http.HttpServletResponse;

/** 通过 OAuth2 Proxy 的会话检查端点接入企业身份系统，管理凭据始终留在 Console 后端。 */
@RestController
public class EnterpriseLogin {
    private final ConsoleSsoProvider provider;
    private final URL authEndpoint;
    private final Map<String,String> accounts;

    public EnterpriseLogin(@Value("${kaer.console.sso.auth-url:}") String endpoint,
                           @Value("${kaer.console.sso.accounts:}") String bindings,
                           ObjectMapper mapper, org.springframework.beans.factory.ObjectProvider<ConsoleSsoProvider> providers) throws IOException {
        provider = providers.getIfAvailable();
        authEndpoint = endpoint.isEmpty() ? null : new URL(endpoint);
        accounts = bindings.isEmpty() ? Collections.emptyMap()
                : mapper.readValue(bindings, new TypeReference<Map<String,String>>() {});
        if (authEndpoint != null) {
            boolean local = "127.0.0.1".equals(authEndpoint.getHost()) || "localhost".equals(authEndpoint.getHost());
            if (!("https".equals(authEndpoint.getProtocol()) || (local && "http".equals(authEndpoint.getProtocol()))))
                throw new IllegalArgumentException("SSO auth-url requires HTTPS or loopback HTTP");
            if (accounts.isEmpty() || new HashSet<>(accounts.values()).size() != accounts.size())
                throw new IllegalArgumentException("SSO requires a distinct Kaer admin token per account");
            for (Map.Entry<String,String> account : accounts.entrySet())
                if (account.getKey().trim().isEmpty() || account.getValue() == null || account.getValue().length() < 16)
                    throw new IllegalArgumentException("Invalid SSO account binding");
        }
    }

    @GetMapping("/console-auth/settings")
    public Map<String,Boolean> settings() {
        return Collections.singletonMap("enabled", authEndpoint != null || provider != null);
    }

    @GetMapping("/console-auth/login")
    public void login(HttpServletRequest request,HttpServletResponse response) throws IOException {
        if (provider != null) { provider.startLogin(request,response); return; }
        if (authEndpoint == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        response.sendRedirect("/oauth2/start?rd=%2F%3Fsso%3D1");
    }

    /** 每个企业会话请求重新验证登录态，只接受认证服务响应中的身份。 */
    public String authorization(HttpServletRequest request) throws IOException {
        if (!"sso".equals(request.getHeader("X-Kaer-Console"))) return request.getHeader("Authorization");
        if (provider != null) {
            String credential = provider.adminToken(request);
            if (credential == null || credential.isEmpty()) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
            return "Bearer " + credential;
        }
        String cookies = request.getHeader("Cookie");
        if (authEndpoint == null || cookies == null) throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        HttpURLConnection auth = (HttpURLConnection) authEndpoint.openConnection();
        try {
            auth.setInstanceFollowRedirects(false);
            auth.setConnectTimeout(3000);
            auth.setReadTimeout(5000);
            auth.setRequestProperty("Cookie", cookies);
            int status = auth.getResponseCode();
            if (status == 401 || status == 403) throw new ResponseStatusException(HttpStatus.valueOf(status));
            if (status != 202) throw new ResponseStatusException(HttpStatus.BAD_GATEWAY);
            String account = auth.getHeaderField("X-Auth-Request-User");
            String token = account == null ? null : accounts.get(account);
            if (token == null) throw new ResponseStatusException(HttpStatus.FORBIDDEN);
            return "Bearer " + token;
        } finally {
            auth.disconnect();
        }
    }
}
