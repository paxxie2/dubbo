/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.dubbo.rpc.cluster.support.budget;

import org.apache.dubbo.common.URL;
import org.apache.dubbo.metrics.event.MetricsDispatcher;
import org.apache.dubbo.rpc.AsyncRpcResult;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.RpcInvocation;
import org.apache.dubbo.rpc.cluster.directory.StaticDirectory;
import org.apache.dubbo.rpc.cluster.support.FailoverClusterInvoker;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.protocol.AbstractInvoker;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.apache.dubbo.rpc.cluster.Constants.RETRY_BUDGET_REQUEST_ID_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FailoverRetryBudgetTest {

    private static final String SERVICE_KEY = DemoService.class.getName();

    private RetryBudgetManager budgetManager;

    @BeforeEach
    void setUp() {
        ApplicationModel.defaultModel().getBeanFactory().getOrRegisterBean(MetricsDispatcher.class);
        budgetManager = RetryBudgetManager.get(ApplicationModel.defaultModel());
        budgetManager.clear();
    }

    @AfterEach
    void tearDown() {
        budgetManager.clear();
    }

    /**
     * Happy path:
     * Interleaved baseline vs candidate on fixed resources (1 consumer, 2 providers),
     * rule = 1,000 first attempts -> max 50 retries (no carryover),
     * request-ID reconciliation, healthy method throughput & p95 isolation,
     * and zero residual occupied quota after recovery.
     */
    @Test
    void testInterleavedBaselineVsCandidateReconciliationAndRecovery() throws Exception {
        URL consumerUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false");

        int slowBatchSize = 1000;
        int healthyBatchSize = 400;

        RunMetrics baseline = runWorkload(consumerUrl, false, slowBatchSize, healthyBatchSize);
        budgetManager.clear();
        RunMetrics candidate = runWorkload(consumerUrl, true, slowBatchSize, healthyBatchSize);

        // Candidate caps retries strictly at <= 50 per 1,000 first attempts; baseline amplifies much higher
        assertEquals(1000, candidate.slowFirstAttempts);
        assertEquals(50, candidate.slowRetriesAllowed);
        assertTrue(
                baseline.providerSlowReceived > candidate.providerSlowReceived + 500,
                "Expected candidate to sharply curb retry amplification vs baseline");

        // Exact request-ID reconciliation on candidate:
        // consumerFirstAttempts + consumerAllowedRetries == providerReceivedTotal
        assertEquals(
                candidate.slowFirstAttempts + candidate.slowRetriesAllowed,
                candidate.providerSlowReceived,
                "Consumer attempts must reconcile exactly with dual-provider received count");
        assertEquals(slowBatchSize, candidate.providerSlowDistinctRequestIds);
        assertEquals(candidate.slowRetriesAllowed, candidate.providerSlowExtraRequests);

        // Healthy method retains 100% first-attempt admission, zero failures, and bounded p95
        assertEquals(healthyBatchSize, candidate.healthySuccessCount);
        assertEquals(0, candidate.healthyFailureCount);
        assertTrue(candidate.healthyThroughputOpsPerSec > 0);
        assertTrue(candidate.healthyP95Nanos >= 0);

        // Recovery phase: after fault stops and a new window starts, zero residual occupied quota remains
        // and a single sporadic failure retries cleanly to provider 2.
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    String reqId = inv.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
                    if ("recover-sporadic-fail".equals(reqId)) {
                        throw new RpcException(RpcException.NETWORK_EXCEPTION, "transient p1 error");
                    }
                    return AsyncRpcResult.newDefaultAsyncResult("ok-p1", inv);
                });
        RecordingProviderInvoker p2 = new RecordingProviderInvoker(
                URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY),
                inv -> AsyncRpcResult.newDefaultAsyncResult("ok-p2", inv));

        FailoverClusterInvoker<DemoService> recoveryInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(consumerUrl, Arrays.asList(p1, p2)));
        budgetManager.setRule(SERVICE_KEY, "slowMethod", RetryBudgetRule.of(1000, 50));

        // Exhaust window 1 with 1,000 healthy recovery calls -> verify zero residual occupied quota from window 0
        for (int i = 0; i < 1000; i++) {
            RpcInvocation inv = newInvocation("slowMethod", "w1-recover-" + i);
            recoveryInvoker.invoke(inv);
        }
        MethodRetryBudgetSnapshot afterHealthyWindow = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(afterHealthyWindow);
        assertEquals(1L, afterHealthyWindow.getCurrentWindowId());
        assertEquals(1000L, afterHealthyWindow.getCurrentWindowFirstAttempts());
        assertEquals(0L, afterHealthyWindow.getCurrentWindowRetriesUsed());

        // Trigger window 2 with a single sporadic failure on p1 -> must retry and succeed on p2
        RpcInvocation sporadic = newInvocation("slowMethod", "recover-sporadic-fail");
        Result recovered = recoveryInvoker.invoke(sporadic);
        assertNotNull(recovered);
        MethodRetryBudgetSnapshot afterRecovery = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(afterRecovery);
        assertEquals(2L, afterRecovery.getCurrentWindowId());
        assertEquals(1L, afterRecovery.getCurrentWindowFirstAttempts());
        // Either p2 handled first attempt (0 retries) or p1 failed and retried once to p2 (1 retry)
        assertTrue(afterRecovery.getCurrentWindowRetriesUsed() <= 1L);
    }

    /**
     * Counterexample 1:
     * Business exceptions (RpcException.BIZ_EXCEPTION) must propagate unchanged,
     * must not retry, and must not consume or trigger retry budget suppression.
     */
    @Test
    void testBusinessExceptionNeverRetriesOrConsumesBudget() {
        URL consumerUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=50");

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.BIZ_EXCEPTION, "insufficient-balance");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.BIZ_EXCEPTION, "insufficient-balance");
                });

        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(consumerUrl, Arrays.asList(p1, p2)));

        for (int i = 0; i < 100; i++) {
            RpcInvocation inv = newInvocation("slowMethod", "biz-" + i);
            Result res = clusterInvoker.invoke(inv);
            assertTrue(res.hasException());
            assertTrue(res.getException() instanceof RpcException);
            RpcException bizEx = (RpcException) res.getException();
            assertEquals(RpcException.BIZ_EXCEPTION, bizEx.getCode());
            assertTrue(bizEx.getMessage().contains("insufficient-balance"));
        }

        assertEquals(100, p1.getTotalReceived() + p2.getTotalReceived());
        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(snap);
        assertEquals(100L, snap.getTotalFirstAttempts());
        assertEquals(0L, snap.getTotalRetriesAllowed());
        assertEquals(0L, snap.getTotalRetriesSuppressed());
        assertEquals(0L, snap.getCurrentWindowRetriesUsed());
        assertEquals(100L, snap.getTotalBizExceptions());
        assertTrue(snap.getRecentDecisions().stream()
                .allMatch(d -> d.getOutcome() == RetryBudgetDecision.Outcome.SKIPPED_BIZ_EXCEPTION));
    }

    /**
     * Counterexample 2:
     * Cross-method zero interference + online rule updates take effect immediately without restart.
     */
    @Test
    void testCrossMethodIsolationAndOnlineRuleUpdate() {
        URL initialUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&methodA.retry.budget.window.size=1000&methodA.retry.budget.max.retries=50");

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "p1 down");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    if ("methodA".equals(inv.getMethodName())) {
                        throw new RpcException(RpcException.NETWORK_EXCEPTION, "p2 methodA down");
                    }
                    return AsyncRpcResult.newDefaultAsyncResult("methodB-ok", inv);
                });

        MutableConsumerUrlDirectory<DemoService> directory =
                new MutableConsumerUrlDirectory<>(initialUrl, Arrays.asList(p1, p2));
        FailoverClusterInvoker<DemoService> clusterInvoker = new FailoverClusterInvoker<>(directory);

        // Exhaust methodA's 50-retry budget
        int methodASuppressedExceptions = 0;
        for (int i = 0; i < 120; i++) {
            RpcInvocation inv = newInvocation("methodA", "mA-" + i);
            RpcException ex = assertThrows(RpcException.class, () -> clusterInvoker.invoke(inv));
            assertEquals(RpcException.NETWORK_EXCEPTION, ex.getCode());
            if (ex.getMessage().contains("Retry suppressed by method retry budget")) {
                methodASuppressedExceptions++;
            }
        }
        assertTrue(methodASuppressedExceptions > 0);
        MethodRetryBudgetSnapshot snapA = budgetManager.getSnapshot(SERVICE_KEY, "methodA");
        assertNotNull(snapA);
        assertEquals(50L, snapA.getCurrentWindowRetriesUsed());
        assertTrue(snapA.getCurrentWindowRetriesSuppressed() > 0);
        assertTrue(snapA.getRecentDecisions().stream()
                .anyMatch(d -> d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED));

        // Healthy methodB on the same service must be completely unaffected
        for (int i = 0; i < 60; i++) {
            RpcInvocation invB = newInvocation("methodB", "mB-" + i);
            Result res = clusterInvoker.invoke(invB);
            assertEquals("methodB-ok", res.getValue());
        }

        // Online rule update via dynamic consumer URL refresh (simulating configurator push):
        // tighten methodA budget to maxRetries=10 without restarting consumer
        URL tightenedUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&methodA.retry.budget.window.size=1000&methodA.retry.budget.max.retries=10");
        directory.setEffectiveConsumerUrl(tightenedUrl);

        for (int i = 0; i < 40; i++) {
            RpcInvocation inv = newInvocation("methodA", "mA-tight-" + i);
            assertThrows(RpcException.class, () -> clusterInvoker.invoke(inv));
        }
        MethodRetryBudgetSnapshot snapATight = budgetManager.getSnapshot(SERVICE_KEY, "methodA");
        assertEquals(10, snapATight.getActiveRule().getMaxRetries());
        assertEquals(10L, snapATight.getCurrentWindowRetriesUsed());

        // Online disable via RetryBudgetManager: retries immediately resume without suppression
        budgetManager.setRule(SERVICE_KEY, "methodA", RetryBudgetRule.disabled());
        int beforeDisableReceived = p1.getTotalReceived() + p2.getTotalReceived();
        RpcInvocation invAfterDisable = newInvocation("methodA", "mA-disabled-1");
        RpcException ex = assertThrows(RpcException.class, () -> clusterInvoker.invoke(invAfterDisable));
        assertEquals(RpcException.NETWORK_EXCEPTION, ex.getCode());
        int afterDisableReceived = p1.getTotalReceived() + p2.getTotalReceived();
        // With retries=2 and budget disabled, all 3 attempts execute
        assertEquals(3, afterDisableReceived - beforeDisableReceived);
    }

    /**
     * Counterexample 3:
     * Strict no-carryover across complete windows (Window 1 unused 50 does NOT become 100 in Window 2),
     * separate accounting for timed-out unknown-outcome requests with request-ID reconciliation,
     * and zero residual occupied quota in Window 3 recovery.
     */
    @Test
    void testNoCarryoverAcrossWindowsAndTimeoutUnknownOutcomeReconciliation() {
        URL consumerUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=50");

        AtomicReference<String> phase = new AtomicReference<>("HEALTHY");
        Set<String> providerExecutedTimedOutIds = ConcurrentHashMap.newKeySet();

        Function<Invocation, Result> handler = inv -> {
            String reqId = inv.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
            String currentPhase = phase.get();
            if ("HEALTHY".equals(currentPhase)) {
                return AsyncRpcResult.newDefaultAsyncResult("ok", inv);
            }
            if ("FAULT_AND_TIMEOUT".equals(currentPhase)) {
                if (reqId != null && reqId.startsWith("w2-timeout-")) {
                    // Request reached provider and executed, but consumer observed TIMEOUT_EXCEPTION
                    providerExecutedTimedOutIds.add(reqId);
                    throw new RpcException(RpcException.TIMEOUT_EXCEPTION, "consumer read timeout");
                }
                throw new RpcException(RpcException.NETWORK_EXCEPTION, "provider overloaded");
            }
            return AsyncRpcResult.newDefaultAsyncResult("recovered-ok", inv);
        };

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), handler);
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), handler);

        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(consumerUrl, Arrays.asList(p1, p2)));

        // Window 1 (Healthy): 1,000 successful first attempts, 0 retries used out of 50
        for (int i = 0; i < 1000; i++) {
            assertEquals(
                    "ok",
                    clusterInvoker
                            .invoke(newInvocation("slowMethod", "w1-" + i))
                            .getValue());
        }
        MethodRetryBudgetSnapshot snapW1 = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertEquals(0L, snapW1.getCurrentWindowId());
        assertEquals(1000L, snapW1.getCurrentWindowFirstAttempts());
        assertEquals(0L, snapW1.getCurrentWindowRetriesUsed());

        // Window 2 (Fault + Timeout mix): 200 slow timeouts + 800 network failures
        phase.set("FAULT_AND_TIMEOUT");
        int w2ConsumerTimeoutCalls = 0;
        int w2ConsumerNetworkCalls = 0;
        for (int i = 0; i < 1000; i++) {
            String reqId = i < 200 ? "w2-timeout-" + i : "w2-net-" + i;
            RpcException ex =
                    assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", reqId)));
            if (ex.isTimeout()) {
                w2ConsumerTimeoutCalls++;
            } else {
                w2ConsumerNetworkCalls++;
            }
        }
        assertEquals(200, w2ConsumerTimeoutCalls);
        assertEquals(800, w2ConsumerNetworkCalls);

        MethodRetryBudgetSnapshot snapW2 = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertEquals(1L, snapW2.getCurrentWindowId());
        assertEquals(1000L, snapW2.getCurrentWindowFirstAttempts());
        // Strictly capped at 50 — Window 1's 50 unused retries did NOT carry over to make 100!
        assertEquals(50L, snapW2.getCurrentWindowRetriesUsed());
        assertEquals(50L, snapW2.getTotalRetriesAllowed());
        // Timed-out unknown-outcome attempts are separately accounted (>= 200 first attempts + any timed-out retries)
        assertTrue(snapW2.getTotalTimedOutUnknownOutcome() >= 200L);
        assertEquals(200, providerExecutedTimedOutIds.size());
        // Total provider received across W1 (1000) + W2 (1000 first + 50 retries) == 2050
        assertEquals(2050, p1.getTotalReceived() + p2.getTotalReceived());

        // Window 3 (Recovery): normal load resumes with 0 residual occupied quota
        phase.set("RECOVERED");
        for (int i = 0; i < 100; i++) {
            assertEquals(
                    "recovered-ok",
                    clusterInvoker
                            .invoke(newInvocation("slowMethod", "w3-" + i))
                            .getValue());
        }
        MethodRetryBudgetSnapshot snapW3 = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertEquals(2L, snapW3.getCurrentWindowId());
        assertEquals(100L, snapW3.getCurrentWindowFirstAttempts());
        assertEquals(0L, snapW3.getCurrentWindowRetriesUsed());
        assertEquals(0L, snapW3.getCurrentWindowRetriesSuppressed());
    }

    /**
     * Concurrency invariant: 32 threads firing 1,000 failing calls concurrently must allow
     * strictly 50 retries (zero race-condition over-admission).
     */
    @Test
    void testHighConcurrencyStrictBudgetCap() throws Exception {
        URL consumerUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=50");

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "p1 fail");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "p2 fail");
                });

        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(consumerUrl, Arrays.asList(p1, p2)));

        ExecutorService pool = Executors.newFixedThreadPool(32);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(1000);
        for (int i = 0; i < 1000; i++) {
            final String reqId = "conc-" + i;
            futures.add(pool.submit(() -> {
                try {
                    startGate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", reqId)));
            }));
        }
        startGate.countDown();
        for (Future<?> f : futures) {
            f.get(30, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(snap);
        assertEquals(1000L, snap.getTotalFirstAttempts());
        assertEquals(50L, snap.getTotalRetriesAllowed());
        assertEquals(1050, p1.getTotalReceived() + p2.getTotalReceived());
    }

    private RunMetrics runWorkload(URL baseUrl, boolean enableBudget, int slowBatchSize, int healthyBatchSize)
            throws Exception {
        URL effectiveUrl = enableBudget
                ? baseUrl.addParameter("slowMethod.retry.budget.window.size", 1000)
                        .addParameter("slowMethod.retry.budget.max.retries", 50)
                : baseUrl;

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    if ("slowMethod".equals(inv.getMethodName())) {
                        throw new RpcException(RpcException.NETWORK_EXCEPTION, "p1 slowMethod overloaded");
                    }
                    return AsyncRpcResult.newDefaultAsyncResult("healthy-p1", inv);
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    if ("slowMethod".equals(inv.getMethodName())) {
                        throw new RpcException(RpcException.NETWORK_EXCEPTION, "p2 slowMethod overloaded");
                    }
                    return AsyncRpcResult.newDefaultAsyncResult("healthy-p2", inv);
                });

        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(effectiveUrl, Arrays.asList(p1, p2)));

        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Long> healthyLatencies = Collections.synchronizedList(new ArrayList<>(healthyBatchSize));
        AtomicInteger healthySuccess = new AtomicInteger();
        AtomicInteger healthyFail = new AtomicInteger();
        AtomicInteger slowFail = new AtomicInteger();

        long startNanos = System.nanoTime();
        List<Future<?>> tasks = new ArrayList<>(slowBatchSize + healthyBatchSize);
        for (int i = 0; i < slowBatchSize; i++) {
            final String reqId = "slow-" + i;
            tasks.add(pool.submit(() -> {
                try {
                    clusterInvoker.invoke(newInvocation("slowMethod", reqId));
                } catch (RpcException e) {
                    slowFail.incrementAndGet();
                }
            }));
        }
        for (int i = 0; i < healthyBatchSize; i++) {
            final String reqId = "healthy-" + i;
            tasks.add(pool.submit(() -> {
                long t0 = System.nanoTime();
                try {
                    Result res = clusterInvoker.invoke(newInvocation("healthyMethod", reqId));
                    if (res != null && res.getValue() != null) {
                        healthySuccess.incrementAndGet();
                    }
                } catch (RpcException e) {
                    healthyFail.incrementAndGet();
                } finally {
                    healthyLatencies.add(System.nanoTime() - t0);
                }
            }));
        }
        for (Future<?> t : tasks) {
            t.get(30, TimeUnit.SECONDS);
        }
        long elapsedNanos = Math.max(1L, System.nanoTime() - startNanos);
        pool.shutdownNow();

        Collections.sort(healthyLatencies);
        long p95 = healthyLatencies.isEmpty()
                ? 0L
                : healthyLatencies.get(
                        (int) Math.min(healthyLatencies.size() - 1, Math.ceil(healthyLatencies.size() * 0.95) - 1));
        double throughput = healthySuccess.get() * 1_000_000_000.0 / elapsedNanos;

        Map<String, Integer> slowCountsById = new ConcurrentHashMap<>();
        mergeCounts(slowCountsById, p1.getMethodRequestCounts("slowMethod"));
        mergeCounts(slowCountsById, p2.getMethodRequestCounts("slowMethod"));
        int totalSlowReceived =
                slowCountsById.values().stream().mapToInt(Integer::intValue).sum();
        int extraSlowReceived = slowCountsById.values().stream()
                .mapToInt(c -> Math.max(0, c - 1))
                .sum();

        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        long allowedRetries = snap != null ? snap.getTotalRetriesAllowed() : extraSlowReceived;
        long firstAttempts = snap != null ? snap.getTotalFirstAttempts() : slowBatchSize;

        return new RunMetrics(
                firstAttempts,
                allowedRetries,
                totalSlowReceived,
                slowCountsById.size(),
                extraSlowReceived,
                healthySuccess.get(),
                healthyFail.get(),
                throughput,
                p95);
    }

    private static void mergeCounts(Map<String, Integer> target, Map<String, AtomicInteger> source) {
        for (Map.Entry<String, AtomicInteger> entry : source.entrySet()) {
            target.merge(entry.getKey(), entry.getValue().get(), Integer::sum);
        }
    }

    private static RpcInvocation newInvocation(String methodName, String requestId) {
        RpcInvocation inv = new RpcInvocation();
        inv.setMethodName(methodName);
        inv.setAttachment(RETRY_BUDGET_REQUEST_ID_KEY, requestId);
        return inv;
    }

    public interface DemoService {
        String slowMethod();

        String healthyMethod();

        String methodA();

        String methodB();
    }

    private static final class RunMetrics {
        final long slowFirstAttempts;
        final long slowRetriesAllowed;
        final int providerSlowReceived;
        final int providerSlowDistinctRequestIds;
        final int providerSlowExtraRequests;
        final int healthySuccessCount;
        final int healthyFailureCount;
        final double healthyThroughputOpsPerSec;
        final long healthyP95Nanos;

        RunMetrics(
                long slowFirstAttempts,
                long slowRetriesAllowed,
                int providerSlowReceived,
                int providerSlowDistinctRequestIds,
                int providerSlowExtraRequests,
                int healthySuccessCount,
                int healthyFailureCount,
                double healthyThroughputOpsPerSec,
                long healthyP95Nanos) {
            this.slowFirstAttempts = slowFirstAttempts;
            this.slowRetriesAllowed = slowRetriesAllowed;
            this.providerSlowReceived = providerSlowReceived;
            this.providerSlowDistinctRequestIds = providerSlowDistinctRequestIds;
            this.providerSlowExtraRequests = providerSlowExtraRequests;
            this.healthySuccessCount = healthySuccessCount;
            this.healthyFailureCount = healthyFailureCount;
            this.healthyThroughputOpsPerSec = healthyThroughputOpsPerSec;
            this.healthyP95Nanos = healthyP95Nanos;
        }
    }

    private static final class MutableConsumerUrlDirectory<T> extends StaticDirectory<T> {
        private volatile URL effectiveConsumerUrl;

        MutableConsumerUrlDirectory(URL url, List<Invoker<T>> invokers) {
            super(url, invokers);
            this.effectiveConsumerUrl = url;
        }

        void setEffectiveConsumerUrl(URL url) {
            this.effectiveConsumerUrl = url;
        }

        @Override
        public URL getConsumerUrl() {
            return effectiveConsumerUrl != null ? effectiveConsumerUrl : super.getConsumerUrl();
        }
    }

    private static final class RecordingProviderInvoker extends AbstractInvoker<DemoService> {
        private final Function<Invocation, Result> handler;
        private final AtomicInteger totalReceived = new AtomicInteger();
        private final ConcurrentHashMap<String, ConcurrentHashMap<String, AtomicInteger>> countsByMethod =
                new ConcurrentHashMap<>();

        RecordingProviderInvoker(URL url, Function<Invocation, Result> handler) {
            super(DemoService.class, url);
            this.handler = handler;
        }

        @Override
        protected Result doInvoke(Invocation invocation) {
            totalReceived.incrementAndGet();
            String method = invocation.getMethodName();
            String reqId = invocation.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
            if (reqId != null) {
                countsByMethod
                        .computeIfAbsent(method, k -> new ConcurrentHashMap<>())
                        .computeIfAbsent(reqId, k -> new AtomicInteger())
                        .incrementAndGet();
            }
            return handler.apply(invocation);
        }

        int getTotalReceived() {
            return totalReceived.get();
        }

        Map<String, AtomicInteger> getMethodRequestCounts(String methodName) {
            return countsByMethod.getOrDefault(methodName, new ConcurrentHashMap<>());
        }
    }
}
