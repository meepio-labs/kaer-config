package meepio.kaer.console;

import java.io.IOException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

/** 企业适配器以服务端验证的身份解析已授权的 Kaer 管理令牌。 */
public interface ConsoleSsoProvider {
    void startLogin(HttpServletRequest request, HttpServletResponse response) throws IOException;
    String adminToken(HttpServletRequest request) throws IOException;
}
