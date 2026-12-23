package meepio.kaer.spring;

import meepio.kaer.core.listener.KaerConfigChangedEvent;
import meepio.kaer.spring.binding.KaerBindingConfiguration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import static org.junit.Assert.*;

public class KaerRefreshBridgeTest {
    @Test public void rejectsDuplicateSubscriptionsBeforeOpeningAClient() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            Map<String,Object> config = new HashMap<>();
            config.put("kaer.data-set-ids", "order, limits");
            config.put("kaer.optional-data-set-ids", " order ");
            context.getEnvironment().getPropertySources().addLast(
                    new org.springframework.core.env.MapPropertySource("config", config));
            KaerSpringBootstrap bootstrap = new KaerSpringBootstrap();
            bootstrap.setApplicationContext(context);
            Exception error = assertThrows(org.springframework.beans.factory.BeanInitializationException.class,
                    () -> bootstrap.postProcessBeanFactory(context.getBeanFactory()));
            assertTrue(error.getMessage().contains("kaer.optional-data-set-ids: order"));
            assertFalse(context.getEnvironment().getPropertySources().contains("kaer:order"));
        }
    }

    @Test public void failedRequiredStartupRemovesOnlyItsOwnSources() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            Map<String,Object> config = new HashMap<>();
            config.put("kaer.data-set-ids", "order");
            config.put("kaer.endpoints", "127.0.0.1:1");
            config.put("kaer.token", "test");
            config.put("kaer.instance", "test");
            config.put("kaer.tls", false);
            config.put("kaer.startup-timeout-ms", 50);
            org.springframework.core.env.MapPropertySource local =
                    new org.springframework.core.env.MapPropertySource("deployment", config);
            context.getEnvironment().getPropertySources().addLast(local);
            KaerSpringBootstrap bootstrap = new KaerSpringBootstrap();
            bootstrap.setApplicationContext(context);
            Exception failure = assertThrows(org.springframework.beans.factory.BeanInitializationException.class,
                    () -> bootstrap.postProcessBeanFactory(context.getBeanFactory()));
            assertTrue(failure.getCause() instanceof java.util.concurrent.TimeoutException);
            assertFalse(context.getEnvironment().getPropertySources().contains("kaer:order"));
            assertSame(local, context.getEnvironment().getPropertySources().get("deployment"));
        }
    }

    private static KaerConfigChangedEvent change(String before, String after) {
        return KaerConfigChangedEvent.between("order", Collections.singletonMap("timeout", before),
                Collections.singletonMap("timeout", after));
    }

    @Test public void deliveryBeforeAttachWaitsAndPreservesSdkOrder() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        KaerRefreshBridge bridge = new KaerRefreshBridge();
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            List<String> received = new CopyOnWriteArrayList<>();
            context.register(KaerBindingConfiguration.class);
            context.addApplicationListener((meepio.kaer.spring.KaerConfigChangedEvent event) ->
                    received.add(event.getChange("timeout").getOldValue() + "->" + event.getChange("timeout").getNewValue()));
            CountDownLatch entered = new CountDownLatch(1);
            Future<?> first = worker.submit(() -> {
                entered.countDown();
                bridge.deliver(change("3", "5"));
            });
            Future<?> second = worker.submit(() -> bridge.deliver(change("5", "8")));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            bridge.attach(context);
            assertThrows(TimeoutException.class, () -> first.get(100, TimeUnit.MILLISECONDS));
            context.refresh();
            second.get(3, TimeUnit.SECONDS);
            first.get();
            assertEquals(Arrays.asList("3->5", "5->8"), received);
        } finally {
            bridge.close();
            worker.shutdownNow();
        }
    }

    @Test public void closeBeforeRefreshCancelsWaitingDelivery() throws Exception {
        KaerRefreshBridge bridge = new KaerRefreshBridge();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            Future<?> waiting = worker.submit(() -> bridge.deliver(change("3", "5")));
            assertThrows(TimeoutException.class, () -> waiting.get(100, TimeUnit.MILLISECONDS));
            bridge.close();
            assertTrue(assertThrows(ExecutionException.class,
                    () -> waiting.get(2, TimeUnit.SECONDS)).getCause() instanceof CancellationException);
        } finally {
            bridge.close();
            worker.shutdownNow();
        }
    }

    @Test public void closeDrainsAnActiveCallbackAndRejectsFurtherDelivery() throws Exception {
        KaerRefreshBridge bridge = new KaerRefreshBridge();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.register(KaerBindingConfiguration.class);
            context.addApplicationListener((meepio.kaer.spring.KaerConfigChangedEvent event) -> {
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("callback timed out");
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            });
            bridge.attach(context);
            context.refresh();
            Future<?> active = workers.submit(() -> bridge.deliver(change("3", "5")));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            Future<?> closing = workers.submit(bridge::close);
            try {
                assertThrows(TimeoutException.class, () -> closing.get(150, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            active.get(2, TimeUnit.SECONDS);
            closing.get(2, TimeUnit.SECONDS);
            assertThrows(CancellationException.class, () -> bridge.deliver(change("5", "8")));
            bridge.close();
        } finally {
            release.countDown();
            workers.shutdownNow();
        }
    }
    @Test public void callbackCanCloseItsOwnBridge() throws Exception {
        KaerRefreshBridge bridge = new KaerRefreshBridge();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.register(KaerBindingConfiguration.class);
            context.addApplicationListener((meepio.kaer.spring.KaerConfigChangedEvent event) -> bridge.close());
            bridge.attach(context);
            context.refresh();
            worker.submit(() -> bridge.deliver(change("3", "5"))).get(2, TimeUnit.SECONDS);
            assertThrows(CancellationException.class, () -> bridge.deliver(change("5", "8")));
        } finally {
            worker.shutdownNow();
        }
    }

    @Test public void repeatedCloseSharesOneDeadlineWhenCallbackIsStuck() throws Exception {
        KaerRefreshBridge bridge = new KaerRefreshBridge();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.register(KaerBindingConfiguration.class);
            context.addApplicationListener((meepio.kaer.spring.KaerConfigChangedEvent event) -> {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            bridge.attach(context);
            context.refresh();
            Future<?> callback = workers.submit(() -> bridge.deliver(change("3", "5")));
            try {
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                Future<?> closing = workers.submit(bridge::close);
                closing.get(7, TimeUnit.SECONDS);
                workers.submit(bridge::close).get(1, TimeUnit.SECONDS);
                assertFalse(callback.isDone());
                assertThrows(CancellationException.class, () -> bridge.deliver(change("5", "8")));
            } finally {
                release.countDown();
            }
            callback.get(2, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            workers.shutdownNow();
        }
    }
}
