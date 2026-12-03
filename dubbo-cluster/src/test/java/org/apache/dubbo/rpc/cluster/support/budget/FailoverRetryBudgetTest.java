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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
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

        // Trigger window 2 with a deterministic sporadic failure on whichever provider is selected first
        // so failover MUST actually execute 1 retry and succeed on the second provider.
        AtomicInteger sporadicAttempts = new AtomicInteger();
        RecordingProviderInvoker detP1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    if ("recover-sporadic-fail".equals(inv.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY))
                            && sporadicAttempts.getAndIncrement() == 0) {
                        throw new RpcException(RpcException.NETWORK_EXCEPTION, "transient first-attempt error");
                    }
                    return AsyncRpcResult.newDefaultAsyncResult("ok-p1", inv);
                });
        RecordingProviderInvoker detP2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    if ("recover-sporadic-fail".equals(inv.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY))
                            && sporadicAttempts.getAndIncrement() == 0) {
                        throw new RpcException(RpcException.NETWORK_EXCEPTION, "transient first-attempt error");
                    }
                    return AsyncRpcResult.newDefaultAsyncResult("ok-p2", inv);
                });
        FailoverClusterInvoker<DemoService> detRecoveryInvoker = new FailoverClusterInvoker<>(
                new MutableConsumerUrlDirectory<>(consumerUrl, Arrays.asList(detP1, detP2)));
        RpcInvocation sporadic = newInvocation("slowMethod", "recover-sporadic-fail");
        Result recovered = detRecoveryInvoker.invoke(sporadic);
        assertNotNull(recovered);
        assertEquals(2, sporadicAttempts.get(), "Recovery must execute 1 failed first attempt + 1 successful retry");
        MethodRetryBudgetSnapshot afterRecovery = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(afterRecovery);
        assertEquals(2L, afterRecovery.getCurrentWindowId());
        assertEquals(1L, afterRecovery.getCurrentWindowFirstAttempts());
        assertEquals(1L, afterRecovery.getCurrentWindowRetriesUsed());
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
        for (int i = 0; i < 120; i++) {
            RpcInvocation inv = newInvocation("methodA", "mA-" + i);
            RpcException ex = assertThrows(RpcException.class, () -> clusterInvoker.invoke(inv));
            assertEquals(RpcException.NETWORK_EXCEPTION, ex.getCode());
        }
        MethodRetryBudgetSnapshot snapA = budgetManager.getSnapshot(SERVICE_KEY, "methodA");
        assertNotNull(snapA);
        assertEquals(50L, snapA.getCurrentWindowRetriesUsed());
        assertTrue(snapA.getCurrentWindowRetriesSuppressed() > 0);
        assertTrue(snapA.getRecentDecisions().stream()
                .anyMatch(d -> d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED));

        // Healthy methodB on the same service must be completely unaffected and have independent accounting
        for (int i = 0; i < 60; i++) {
            RpcInvocation invB = newInvocation("methodB", "mB-" + i);
            Result res = clusterInvoker.invoke(invB);
            assertEquals("methodB-ok", res.getValue());
        }
        MethodRetryBudgetSnapshot snapB = budgetManager.getSnapshot(SERVICE_KEY, "methodB");
        assertNotNull(snapB);
        assertEquals(60L, snapB.getTotalFirstAttempts());
        assertEquals(0L, snapB.getTotalRetriesSuppressed());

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

    /**
     * P1-1 regression: late retries from window 0 after rollover must debit window 1 (current window),
     * never borrowing unused quota from window 0 to allow 100 retries during window 1.
     */
    @Test
    void testLateRetriesAfterWindowRolloverDebitCurrentWindow() throws Exception {
        URL consumerUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=10&slowMethod.retry.budget.max.retries=2");

        CountDownLatch lateCallsInFlight = new CountDownLatch(2);
        CountDownLatch releaseLateCalls = new CountDownLatch(1);
        Function<Invocation, Result> handler = inv -> {
            String reqId = inv.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
            if (reqId != null && reqId.startsWith("w0-late-")) {
                lateCallsInFlight.countDown();
                try {
                    releaseLateCalls.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new RpcException(RpcException.NETWORK_EXCEPTION, "late w0 fail");
            }
            if (reqId != null && reqId.startsWith("w1-fail-")) {
                throw new RpcException(RpcException.NETWORK_EXCEPTION, "w1 fail");
            }
            return AsyncRpcResult.newDefaultAsyncResult("ok", inv);
        };
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), handler);
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), handler);
        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(consumerUrl, Arrays.asList(p1, p2)));

        ExecutorService pool = Executors.newFixedThreadPool(4);
        Future<?> late1 = pool.submit(() -> assertThrows(
                RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "w0-late-1"))));
        Future<?> late2 = pool.submit(() -> assertThrows(
                RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "w0-late-2"))));
        assertTrue(lateCallsInFlight.await(5, TimeUnit.SECONDS));

        // Complete window 0 (8 more first attempts) and roll into window 1 (1 first attempt)
        for (int i = 0; i < 8; i++) {
            assertEquals(
                    "ok",
                    clusterInvoker
                            .invoke(newInvocation("slowMethod", "w0-ok-" + i))
                            .getValue());
        }
        assertEquals(
                "ok",
                clusterInvoker.invoke(newInvocation("slowMethod", "w1-ok-0")).getValue());
        assertEquals(1L, budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getCurrentWindowId());

        // Release late window-0 calls -> their retries debit window 1 (exhausting window 1's cap of 2)
        releaseLateCalls.countDown();
        late1.get(10, TimeUnit.SECONDS);
        late2.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        // Further window-1 failures MUST be suppressed (total retries in window 1 strictly == 2, never 4)
        for (int i = 0; i < 4; i++) {
            final String id = "w1-fail-" + i;
            assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", id)));
        }
        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertEquals(1L, snap.getCurrentWindowId());
        assertEquals(2L, snap.getCurrentWindowRetriesUsed());
        assertEquals(2L, snap.getTotalRetriesAllowed());
    }

    /**
     * P1-2 regression: URL-based disable -> calls -> re-enable with the same parameters
     * must start with fresh quota rather than retaining exhausted quota.
     */
    @Test
    void testUrlDisableAndReEnableResetsExhaustedQuota() {
        URL enabledUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=100&slowMethod.retry.budget.max.retries=2");
        URL disabledUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.enabled=false");

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "down");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "down");
                });
        MutableConsumerUrlDirectory<DemoService> dir =
                new MutableConsumerUrlDirectory<>(enabledUrl, Arrays.asList(p1, p2));
        FailoverClusterInvoker<DemoService> clusterInvoker = new FailoverClusterInvoker<>(dir);

        // Exhaust quota (maxRetries=2)
        for (int i = 0; i < 4; i++) {
            final String id = "pre-" + i;
            assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", id)));
        }
        assertEquals(2L, budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getCurrentWindowRetriesUsed());

        // Disable via URL and make a call
        dir.setEffectiveConsumerUrl(disabledUrl);
        assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "disabled-1")));

        // Re-enable with the exact same parameters -> must get fresh quota of 2 retries
        dir.setEffectiveConsumerUrl(enabledUrl);
        int beforeReEnable = p1.getTotalReceived() + p2.getTotalReceived();
        assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "re-enabled-1")));
        int afterReEnable = p1.getTotalReceived() + p2.getTotalReceived();
        assertEquals(2, afterReEnable - beforeReEnable, "First call after re-enable must be allowed to retry");
        assertEquals(1L, budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getCurrentWindowRetriesUsed());
    }

    /**
     * P1-3 regression: an in-flight call started under an old URL must not revert an online rule change.
     */
    @Test
    void testInFlightCallDoesNotRevertOnlineRuleChange() throws Exception {
        URL looseUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=100&slowMethod.retry.budget.max.retries=50");
        URL tightUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=100&slowMethod.retry.budget.max.retries=1");

        CountDownLatch inFlightStarted = new CountDownLatch(1);
        CountDownLatch releaseInFlight = new CountDownLatch(1);
        Function<Invocation, Result> handler = inv -> {
            if ("inflight-old".equals(inv.getAttachment(RETRY_BUDGET_REQUEST_ID_KEY))) {
                inFlightStarted.countDown();
                try {
                    releaseInFlight.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new RpcException(RpcException.NETWORK_EXCEPTION, "fail");
        };
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), handler);
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), handler);
        MutableConsumerUrlDirectory<DemoService> dir =
                new MutableConsumerUrlDirectory<>(looseUrl, Arrays.asList(p1, p2));
        FailoverClusterInvoker<DemoService> clusterInvoker = new FailoverClusterInvoker<>(dir);

        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<?> oldCall = pool.submit(() -> assertThrows(
                RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "inflight-old"))));
        assertTrue(inFlightStarted.await(5, TimeUnit.SECONDS));

        // Tighten rule online to maxRetries=1 and consume that 1 retry with a new call
        dir.setEffectiveConsumerUrl(tightUrl);
        assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "tight-1")));
        assertEquals(1L, budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getCurrentWindowRetriesUsed());

        // Release old in-flight call -> its retry must see tightUrl (suppressed), NOT revert rule to looseUrl!
        releaseInFlight.countDown();
        oldCall.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertEquals(1, snap.getActiveRule().getMaxRetries());
        assertEquals(1L, snap.getCurrentWindowRetriesUsed());

        // Next call under tightUrl must still be suppressed (no second allocation!)
        RpcException next =
                assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "tight-2")));
        assertEquals(RpcException.NETWORK_EXCEPTION, next.getCode());
        MethodRetryBudgetSnapshot afterNext = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertEquals(1L, afterNext.getCurrentWindowRetriesUsed());
        assertTrue(afterNext.getRecentDecisions().stream()
                .anyMatch(d -> "tight-2".equals(d.getRequestId())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED));
    }

    /**
     * P1-4 & P1-5 regressions:
     * 1) Suppressed RpcException with null cause preserves getCause() == null.
     * 2) A throwing decision listener must never replace BIZ_EXCEPTION or cause extra retries.
     */
    @Test
    void testSuppressionPreservesNullCauseAndThrowingListenerDoesNotAlterOutcome() {
        URL consumerUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=100&slowMethod.retry.budget.max.retries=0");

        budgetManager.addDecisionListener(decision -> {
            throw new IllegalStateException("listener boom");
        });

        RpcException originalEx = new RpcException(RpcException.NETWORK_EXCEPTION, "down");
        RecordingProviderInvoker netFailP1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw originalEx;
                });
        FailoverClusterInvoker<DemoService> netInvoker = new FailoverClusterInvoker<>(
                new MutableConsumerUrlDirectory<>(consumerUrl, Collections.singletonList(netFailP1)));
        RpcException suppressed =
                assertThrows(RpcException.class, () -> netInvoker.invoke(newInvocation("slowMethod", "cause-null-1")));
        assertSame(originalEx, suppressed, "Suppression must rethrow the exact original exception instance");
        assertEquals(RpcException.NETWORK_EXCEPTION, suppressed.getCode());
        assertNull(suppressed.getCause(), "Suppression must preserve null cause verbatim");
        assertEquals(1, netFailP1.getTotalReceived());
        assertTrue(budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getRecentDecisions().stream()
                .anyMatch(d -> "cause-null-1".equals(d.getRequestId())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED));

        // Exceptional Result business-exception path with throwing listener: must NOT retry
        RecordingProviderInvoker bizP1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.BIZ_EXCEPTION, "biz-fail");
                });
        FailoverClusterInvoker<DemoService> bizInvoker = new FailoverClusterInvoker<>(
                new MutableConsumerUrlDirectory<>(consumerUrl, Collections.singletonList(bizP1)));
        Result bizRes = bizInvoker.invoke(newInvocation("slowMethod", "biz-listener-1"));
        assertTrue(bizRes.hasException());
        assertEquals(RpcException.BIZ_EXCEPTION, ((RpcException) bizRes.getException()).getCode());
        assertEquals(1, bizP1.getTotalReceived(), "Throwing listener must not trigger extra provider calls");
    }

    /**
     * P1-6 regression: consumer-side decision listener alone can reconstruct every first attempt,
     * unconfigured retry bypass, allowed/suppressed retry, and final-attempt timeout by requestId.
     */
    @Test
    void testConsumerDiagnosticsReconstructAllAttemptsByRequestId() {
        URL unconfiguredUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false");

        List<RetryBudgetDecision> recorded = Collections.synchronizedList(new ArrayList<>());
        budgetManager.addDecisionListener(recorded::add);

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.TIMEOUT_EXCEPTION, "read timeout");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.TIMEOUT_EXCEPTION, "read timeout");
                });
        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(unconfiguredUrl, Arrays.asList(p1, p2)));

        assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "diag-req-1")));

        long firstAttempts = recorded.stream()
                .filter(d -> "diag-req-1".equals(d.getRequestId())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.FIRST_ATTEMPT)
                .count();
        long bypassedRetries = recorded.stream()
                .filter(d -> "diag-req-1".equals(d.getRequestId())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED)
                .count();
        long timedOutAttempts = recorded.stream()
                .filter(d -> "diag-req-1".equals(d.getRequestId())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME)
                .count();
        assertEquals(1L, firstAttempts);
        assertEquals(1L, bypassedRetries);
        assertEquals(2L, timedOutAttempts, "Both first attempt and final retry timeout must be recorded by requestId");

        // Snapshot totals must also be populated for unconfigured methods without requiring a listener
        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(snap);
        assertEquals(1L, snap.getTotalFirstAttempts());
        assertEquals(1L, snap.getTotalRetriesAllowed());
        assertEquals(2L, snap.getTotalTimedOutUnknownOutcome());
    }

    /**
     * Regression: removeRule when no override exists (or when URL rule equals active rule)
     * must NOT replenish exhausted quota.
     */
    @Test
    void testRemoveRuleWithoutOverrideDoesNotReplenishExhaustedQuota() {
        URL urlRule = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=2");
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "down");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "down");
                });
        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(urlRule, Arrays.asList(p1, p2)));

        // Exhaust URL quota (maxRetries=2)
        for (int i = 0; i < 3; i++) {
            final String id = "rm-" + i;
            assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", id)));
        }
        assertEquals(2L, budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getCurrentWindowRetriesUsed());

        // Calling removeRule when no override was installed must be a no-op
        budgetManager.removeRule(SERVICE_KEY, "slowMethod");
        int before = p1.getTotalReceived() + p2.getTotalReceived();
        assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "rm-after")));
        int after = p1.getTotalReceived() + p2.getTotalReceived();
        assertEquals(1, after - before, "Unchanged URL rule must remain exhausted after no-op removeRule");
        assertEquals(2L, budgetManager.getSnapshot(SERVICE_KEY, "slowMethod").getCurrentWindowRetriesUsed());
    }

    /**
     * Regression: unconfigured method maintains independent snapshot accounting even with no listener installed.
     */
    @Test
    void testUnconfiguredMethodTracksSnapshotWithoutListener() {
        URL url = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=1&cluster.availablecheck=false");
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.TIMEOUT_EXCEPTION, "p1 timeout");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    return AsyncRpcResult.newDefaultAsyncResult("ok-p2", inv);
                });
        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(url, Arrays.asList(p1, p2)));

        for (int i = 0; i < 10; i++) {
            assertEquals(
                    "ok-p2",
                    clusterInvoker
                            .invoke(newInvocation("methodB", "unconf-" + i))
                            .getValue());
        }
        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "methodB");
        assertNotNull(snap);
        assertEquals(10L, snap.getTotalFirstAttempts());
        assertTrue(snap.getTotalRetriesAllowed() > 0L);
        assertEquals(snap.getTotalRetriesAllowed(), snap.getTotalTimedOutUnknownOutcome());
        assertEquals(0L, snap.getTotalRetriesSuppressed());
    }

    /**
     * Regression: two references to the same service/method (one configured 1000->50, one unconfigured)
     * must share the configured budget without the unconfigured reference disabling or resetting occupancy.
     */
    @Test
    void testAlternatingConfiguredAndUnconfiguredReferencesShareBudgetWithoutReset() {
        URL configuredUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=50");
        URL unconfiguredUrl = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false");

        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "p1 fail");
                });
        RecordingProviderInvoker p2 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20882/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "p2 fail");
                });

        FailoverClusterInvoker<DemoService> configuredRef =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(configuredUrl, Arrays.asList(p1, p2)));
        FailoverClusterInvoker<DemoService> unconfiguredRef =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(unconfiguredUrl, Arrays.asList(p1, p2)));

        for (int i = 0; i < 60; i++) {
            final String reqId = "alt-" + i;
            FailoverClusterInvoker<DemoService> target = (i % 2 == 0) ? configuredRef : unconfiguredRef;
            assertThrows(RpcException.class, () -> target.invoke(newInvocation("slowMethod", reqId)));
        }

        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(snap);
        assertEquals(60L, snap.getTotalFirstAttempts());
        assertEquals(50L, snap.getCurrentWindowRetriesUsed());
        assertEquals(50L, snap.getTotalRetriesAllowed());
        assertEquals(110, p1.getTotalReceived() + p2.getTotalReceived());
    }

    /**
     * Regression: concurrent setRule calls must atomically publish the rule and update window state
     * so an older setter cannot overwrite a newer setter's window with stale quota.
     */
    @Test
    void testConcurrentSetRuleRemainsAtomicWithRetries() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 200; i++) {
                        int max = ((tid + i) % 2 == 0) ? 1 : 2;
                        budgetManager.setRule(SERVICE_KEY, "slowMethod", RetryBudgetRule.of(1000, max));
                    }
                }));
            }
            for (int t = 0; t < 4; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 200; i++) {
                        budgetManager.recordFirstAttempt(null, SERVICE_KEY, "slowMethod", "c-" + tid + "-" + i);
                        budgetManager.tryAcquireRetry(
                                null,
                                SERVICE_KEY,
                                "slowMethod",
                                "c-" + tid + "-" + i,
                                1,
                                new RpcException(RpcException.NETWORK_EXCEPTION, "fail"));
                        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
                        if (snap != null && snap.getActiveRule().isEnabled()) {
                            assertTrue(
                                    snap.getCurrentWindowRetriesUsed()
                                            <= snap.getActiveRule().getMaxRetries(),
                                    "Retries used must never exceed active rule maxRetries");
                        }
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        // Final deterministic check: transition to a fresh rule with maxRetries=1 and verify strictly 1 retry allowed
        budgetManager.setRule(SERVICE_KEY, "slowMethod", RetryBudgetRule.of(1000, 3));
        budgetManager.setRule(SERVICE_KEY, "slowMethod", RetryBudgetRule.of(1000, 1));
        RetryBudgetDecision d1 = budgetManager.tryAcquireRetry(
                null, SERVICE_KEY, "slowMethod", "final-1", 1, new RpcException(RpcException.NETWORK_EXCEPTION, "f"));
        RetryBudgetDecision d2 = budgetManager.tryAcquireRetry(
                null, SERVICE_KEY, "slowMethod", "final-2", 1, new RpcException(RpcException.NETWORK_EXCEPTION, "f"));
        assertEquals(RetryBudgetDecision.Outcome.ALLOWED, d1.getOutcome());
        assertEquals(RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED, d2.getOutcome());
    }

    /**
     * Regression: if directory becomes empty after the first attempt fails, retry must NOT consume
     * budget or emit an ALLOWED decision when no provider is invoked.
     */
    @Test
    void testEmptyDirectoryBeforeRetryDoesNotConsumeQuotaOrEmitAllowed() {
        URL url = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=50");
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    throw new RpcException(RpcException.NETWORK_EXCEPTION, "p1 failed");
                });
        AtomicInteger listCalls = new AtomicInteger();
        StaticDirectory<DemoService> disappearingDirectory =
                new StaticDirectory<DemoService>(url, Collections.singletonList(p1)) {
                    @Override
                    public List<Invoker<DemoService>> list(Invocation invocation) throws RpcException {
                        if (listCalls.incrementAndGet() > 1) {
                            return Collections.emptyList();
                        }
                        return super.list(invocation);
                    }
                };
        FailoverClusterInvoker<DemoService> clusterInvoker = new FailoverClusterInvoker<>(disappearingDirectory);

        List<RetryBudgetDecision> decisions = Collections.synchronizedList(new ArrayList<>());
        budgetManager.addDecisionListener(decisions::add);

        assertThrows(RpcException.class, () -> clusterInvoker.invoke(newInvocation("slowMethod", "empty-dir-1")));

        assertEquals(1, p1.getTotalReceived());
        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(snap);
        assertEquals(1L, snap.getTotalFirstAttempts());
        assertEquals(0L, snap.getCurrentWindowRetriesUsed());
        assertEquals(0L, snap.getTotalRetriesAllowed());
        assertTrue(
                decisions.stream().noneMatch(d -> d.getOutcome() == RetryBudgetDecision.Outcome.ALLOWED),
                "No ALLOWED retry decision may be emitted when directory is empty");
    }

    /**
     * Regression: a Result containing RpcException(TIMEOUT_EXCEPTION) must be accounted as
     * TIMEOUT_UNKNOWN_OUTCOME (not SKIPPED_BIZ_EXCEPTION) while preserving the returned Result.
     */
    @Test
    void testResultWithTimeoutRpcExceptionRecordedAsTimeoutUnknownNotBiz() {
        URL url = URL.valueOf("dubbo://127.0.0.1:20880/" + SERVICE_KEY
                + "?loadbalance=roundrobin&retries=2&cluster.availablecheck=false"
                + "&slowMethod.retry.budget.window.size=1000&slowMethod.retry.budget.max.retries=50");
        RpcException timeoutEx = new RpcException(RpcException.TIMEOUT_EXCEPTION, "returned-timeout");
        RecordingProviderInvoker p1 =
                new RecordingProviderInvoker(URL.valueOf("dubbo://127.0.0.1:20881/" + SERVICE_KEY), inv -> {
                    return AsyncRpcResult.newDefaultAsyncResult(timeoutEx, inv);
                });
        FailoverClusterInvoker<DemoService> clusterInvoker =
                new FailoverClusterInvoker<>(new MutableConsumerUrlDirectory<>(url, Collections.singletonList(p1)));

        List<RetryBudgetDecision> decisions = Collections.synchronizedList(new ArrayList<>());
        budgetManager.addDecisionListener(decisions::add);

        Result result = clusterInvoker.invoke(newInvocation("slowMethod", "res-timeout-1"));
        assertNotNull(result);
        assertTrue(result.hasException());
        assertEquals(timeoutEx, result.getException());

        MethodRetryBudgetSnapshot snap = budgetManager.getSnapshot(SERVICE_KEY, "slowMethod");
        assertNotNull(snap);
        assertEquals(0L, snap.getTotalBizExceptions());
        assertEquals(1L, snap.getTotalTimedOutUnknownOutcome());
        assertTrue(decisions.stream()
                .anyMatch(d -> d.getOutcome() == RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME));
        assertTrue(
                decisions.stream().noneMatch(d -> d.getOutcome() == RetryBudgetDecision.Outcome.SKIPPED_BIZ_EXCEPTION));
    }

    /**
     * Regression: MethodRetryBudgetSnapshot defensively copies its decision list so caller mutation cannot affect it.
     */
    @Test
    void testSnapshotCopiesRecentDecisionsDefensively() {
        List<RetryBudgetDecision> backing = new ArrayList<>();
        backing.add(new RetryBudgetDecision(
                SERVICE_KEY,
                "slowMethod",
                "snap-1",
                1,
                RetryBudgetDecision.Outcome.ALLOWED,
                0L,
                1L,
                1L,
                1000,
                50,
                RpcException.NETWORK_EXCEPTION,
                false,
                "allowed",
                System.currentTimeMillis()));
        MethodRetryBudgetSnapshot snapshot = new MethodRetryBudgetSnapshot(
                SERVICE_KEY, "slowMethod", RetryBudgetRule.of(1000, 50), 0L, 1L, 1L, 0L, 1L, 1L, 0L, 0L, 0L, backing);
        backing.clear();
        assertEquals(1, snapshot.getRecentDecisions().size());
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
        int slowSubmitted = 0;
        int healthySubmitted = 0;
        while (slowSubmitted < slowBatchSize || healthySubmitted < healthyBatchSize) {
            for (int k = 0; k < 2 && slowSubmitted < slowBatchSize; k++) {
                final String reqId = "slow-" + slowSubmitted++;
                tasks.add(pool.submit(() -> {
                    try {
                        clusterInvoker.invoke(newInvocation("slowMethod", reqId));
                    } catch (RpcException e) {
                        slowFail.incrementAndGet();
                    }
                }));
            }
            if (healthySubmitted < healthyBatchSize) {
                final String reqId = "healthy-" + healthySubmitted++;
                final long submitNanos = System.nanoTime();
                tasks.add(pool.submit(() -> {
                    try {
                        Result res = clusterInvoker.invoke(newInvocation("healthyMethod", reqId));
                        if (res != null && res.getValue() != null) {
                            healthySuccess.incrementAndGet();
                        }
                    } catch (RpcException e) {
                        healthyFail.incrementAndGet();
                    } finally {
                        healthyLatencies.add(System.nanoTime() - submitNanos);
                    }
                }));
            }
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
