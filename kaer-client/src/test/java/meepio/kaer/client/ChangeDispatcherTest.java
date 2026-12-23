package meepio.kaer.client;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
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

    @Test public void deliveryConcurrencyIsBoundedByFixedWorkers() throws Exception {
        int workers = 2;
        int dataSets = 6;
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(workers);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(dataSets);
        try (ChangeDispatcher dispatcher = new ChangeDispatcher((id, old, current, initial, version) -> {
            int running = active.incrementAndGet();
            peak.accumulateAndGet(running, Math::max);
            entered.countDown();
            try {
                release.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            } finally {
                active.decrementAndGet();
                finished.countDown();
            }
        }, workers)) {
            for (int i = 0; i < dataSets; i++)
                dispatcher.submit("set-" + i, Collections.emptyMap(), snapshot(i), true, i);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            Thread.sleep(100);
            assertTrue("worker count must stay bounded", peak.get() <= workers);
            assertEquals(workers, peak.get());
            release.countDown();
            assertTrue(finished.await(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test public void closeWaitsForRunningDeliveryAndRejectsLaterSubmissions() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        ChangeDispatcher dispatcher = new ChangeDispatcher((id, old, current, initial, version) -> {
            calls.incrementAndGet();
            entered.countDown();
            try {
                Thread.sleep(120);
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
            }
        }, 1);
        dispatcher.submit("order", Collections.emptyMap(), snapshot(1), true, 1);
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        long started = System.nanoTime();
        dispatcher.close();
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        assertTrue("close should wait for in-flight callback", elapsedMillis >= 80);
        dispatcher.close();
        dispatcher.submit("order", snapshot(1), snapshot(2), false, 2);
        Thread.sleep(100);
        assertEquals(1, calls.get());
    }

    private static Map<String,String> snapshot(int value) {
        return Collections.singletonMap("key", Integer.toString(value));
    }
}
