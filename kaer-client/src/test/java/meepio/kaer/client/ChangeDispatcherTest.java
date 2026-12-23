package meepio.kaer.client;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.Test;
import static org.junit.Assert.*;

public class ChangeDispatcherTest {
    @Test public void saturationPreservesNetChangesAndOtherDataSetsCanProgress() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CountDownLatch independent = new CountDownLatch(1);
        CountDownLatch complete = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();
        try (ChangeDispatcher dispatcher = new ChangeDispatcher((id, old, current, initial, version) -> {
            if (id.equals("other")) {
                independent.countDown();
                return;
            }
            if (initial) {
                entered.countDown();
                try {
                    resume.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            delivered.add(old.get("key") + "-" + current.get("key"));
            if ("40".equals(current.get("key"))) complete.countDown();
        })) {
            dispatcher.submit("order", Collections.emptyMap(), snapshot(0), true, 0);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            for (int i = 1; i <= 40; i++) dispatcher.submit("order", snapshot(i-1), snapshot(i), false, i);
            dispatcher.submit("other", Collections.emptyMap(), snapshot(1), true, 1);
            assertTrue(independent.await(2, TimeUnit.SECONDS));
            resume.countDown();
            assertTrue(complete.await(2, TimeUnit.SECONDS));
            assertEquals(33, delivered.size());
            assertEquals(Arrays.asList("30-31", "31-40"), delivered.subList(31, 33));
        } finally {
            resume.countDown();
        }
    }

    private static Map<String,String> snapshot(int value) {
        return Collections.singletonMap("key", Integer.toString(value));
    }
}
