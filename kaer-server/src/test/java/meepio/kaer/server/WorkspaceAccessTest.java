package meepio.kaer.server;

import meepio.kaer.server.auth.Access;

import java.util.Arrays;
import org.junit.Test;
import org.springframework.web.server.ResponseStatusException;
import static org.junit.Assert.*;

public class WorkspaceAccessTest {
    @Test public void sharedLoginMustSelectAnAuthorizedWorkspace() {
        String admin = "test-administrator", token = "Bearer " + admin;
        Access access = new Access("t/app/dev="+admin+",t/app/test="+admin,
                "t/app/dev=test-client-credential","");
        assertEquals(Arrays.asList("t/app/dev","t/app/test"),access.adminScopes(token));
        assertEquals("t/app/test",access.adminScope(token,"t/app/test"));
        assertEquals(403,assertThrows(ResponseStatusException.class,
                () -> access.adminScope(token,"t/app/product")).getRawStatusCode());
        assertEquals(400,assertThrows(ResponseStatusException.class,
                () -> access.adminScope(token,null)).getRawStatusCode());
    }
}
