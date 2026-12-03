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
package org.apache.dubbo.config;

import org.apache.dubbo.common.utils.NetUtils;
import org.apache.dubbo.config.RealBudgetProviderMain.BizDemoException;
import org.apache.dubbo.config.RealBudgetProviderMain.BudgetBenchService;
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.support.budget.MethodRetryBudgetSnapshot;
import org.apache.dubbo.rpc.cluster.support.budget.RetryBudgetDecision;
import org.apache.dubbo.rpc.cluster.support.budget.RetryBudgetManager;
import org.apache.dubbo.rpc.cluster.support.budget.RetryBudgetRule;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.FrameworkModel;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import static org.apache.dubbo.rpc.cluster.Constants.RETRY_BUDGET_REQUEST_ID_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Multi-process real-runtime Dubbo TCP (Netty) acceptance test:
 * - Spawns 2 separate provider JVMs (isolated heaps, GC, Netty servers) and runs 1 consumer process
 * - Interleaves baseline vs candidate on the same interleaved request batch over a fixed thread pool
 * - Reconciles consumer attempts, timeout-unknown events, and dual-provider receipts PER requestId
 * - Verifies healthyMethod TPS & end-to-end p95 (including queue wait) and prints full comparison metrics
 * - Exercises all runtime counterexamples (BIZ_EXCEPTION, cross-method failover + online rule update,
 *   Window 1 unused -> Window 2 mixed failure/timeout no-carryover, and deterministic P1->P2 recovery failover)
 */
class FailoverRetryBudgetRealRuntimeTest {

    @Test
    void testMultiProcessDualProviderAcceptanceAndCounterexamples() throws Exception {
        int dubboPort1 = NetUtils.getAvailablePort(20910);
        int controlPort1 = NetUtils.getAvailablePort(dubboPort1 + 1);
        int dubboPort2 = NetUtils.getAvailablePort(controlPort1 + 1);
        int controlPort2 = NetUtils.getAvailablePort(dubboPort2 + 1);

        ProviderProcess p1 = startProviderProcess("p1", dubboPort1, controlPort1);
        ProviderProcess p2 = startProviderProcess("p2", dubboPort2, controlPort2);

        FrameworkModel consumerFramework = new FrameworkModel();
        ApplicationModel consumerApp = consumerFramework.newApplication();
        ReferenceConfig<BudgetBenchService> reference = buildConsumer(consumerApp, dubboPort1, dubboPort2);

        try {
            p1.waitUntilReady();
            p2.waitUntilReady();

            BudgetBenchService proxy = reference.get();
            RetryBudgetManager budgetManager = RetryBudgetManager.get(consumerApp);
            String serviceKey = BudgetBenchService.class.getName();

            // Warm up TCP connections to both provider JVMs
            for (int i = 0; i < 10; i++) {
                assertTrue(invokeHealthy(proxy, "warmup-" + i).contains(":healthy:"));
            }
            p1.reset();
            p2.reset();

            // =========================================================================
            // 1) Happy path: Counterbalanced B->C and C->B replay of ONE fixed sequence
            //    with identical request IDs on a fixed 32-thread pool
            // =========================================================================
            p1.setSlowMode("FAULT_SLOW");
            p2.setSlowMode("FAULT_SLOW");
            p1.setHealthyMode("HEALTHY");
            p2.setHealthyMode("HEALTHY");

            List<WorkloadOp> fixedSequence = buildFixedSequence(1000, 400);

            // Round 1: Baseline -> Candidate
            RealRunReport base1 = runFixedSequence(proxy, budgetManager, p1, p2, serviceKey, fixedSequence, false);
            assertPerRequestIdReconciliation("base-r1", base1, 1000);

            RealRunReport cand1 = runFixedSequence(proxy, budgetManager, p1, p2, serviceKey, fixedSequence, true);
            assertPerRequestIdReconciliation("cand-r1", cand1, 1000);

            // Round 2: Candidate -> Baseline (counterbalanced order, identical sequence & request IDs)
            RealRunReport cand2 = runFixedSequence(proxy, budgetManager, p1, p2, serviceKey, fixedSequence, true);
            assertPerRequestIdReconciliation("cand-r2", cand2, 1000);

            RealRunReport base2 = runFixedSequence(proxy, budgetManager, p1, p2, serviceKey, fixedSequence, false);
            assertPerRequestIdReconciliation("base-r2", base2, 1000);

            double avgBaseTps = (base1.healthyThroughputOpsPerSec + base2.healthyThroughputOpsPerSec) / 2.0;
            double avgCandTps = (cand1.healthyThroughputOpsPerSec + cand2.healthyThroughputOpsPerSec) / 2.0;
            double avgBaseP95Ms = (base1.healthyP95Nanos + base2.healthyP95Nanos) / 2_000_000.0;
            double avgCandP95Ms = (cand1.healthyP95Nanos + cand2.healthyP95Nanos) / 2_000_000.0;

            System.out.printf(
                    "[ACCEPTANCE_REPORT] B->C base(retries=%d, tps=%.1f, p95ms=%.2f) cand(retries=%d, extra=%.3f, tps=%.1f, p95ms=%.2f) | "
                            + "C->B cand(retries=%d, extra=%.3f, tps=%.1f, p95ms=%.2f) base(retries=%d, tps=%.1f, p95ms=%.2f) | "
                            + "AVG base(tps=%.1f, p95ms=%.2f) cand(tps=%.1f, p95ms=%.2f)%n",
                    base1.consumerSlowAllowedRetries,
                    base1.healthyThroughputOpsPerSec,
                    base1.healthyP95Nanos / 1_000_000.0,
                    cand1.consumerSlowAllowedRetries,
                    cand1.providerExtraTrafficRatio,
                    cand1.healthyThroughputOpsPerSec,
                    cand1.healthyP95Nanos / 1_000_000.0,
                    cand2.consumerSlowAllowedRetries,
                    cand2.providerExtraTrafficRatio,
                    cand2.healthyThroughputOpsPerSec,
                    cand2.healthyP95Nanos / 1_000_000.0,
                    base2.consumerSlowAllowedRetries,
                    base2.healthyThroughputOpsPerSec,
                    base2.healthyP95Nanos / 1_000_000.0,
                    avgBaseTps,
                    avgBaseP95Ms,
                    avgCandTps,
                    avgCandP95Ms);

            for (RealRunReport cand : new RealRunReport[] {cand1, cand2}) {
                assertEquals(1000L, cand.consumerSlowFirstAttempts);
                assertEquals(50L, cand.consumerSlowAllowedRetries);
                assertTrue(cand.slowFailureRate > 0.9);
                assertTrue(cand.providerExtraTrafficRatio <= 0.055);
                assertEquals(400, cand.healthySuccessCount);
                assertEquals(0, cand.healthyFailureCount);
            }
            for (RealRunReport base : new RealRunReport[] {base1, base2}) {
                assertTrue(
                        base.consumerSlowAllowedRetries >= 1500L,
                        "Baseline retries=2 should heavily amplify retries, got: " + base.consumerSlowAllowedRetries);
            }
            // Counterbalanced non-regression criterion for healthyMethod
            assertTrue(
                    avgCandTps >= avgBaseTps * 0.95,
                    "Candidate avg healthy TPS (" + avgCandTps + ") must not regress vs baseline (" + avgBaseTps + ")");
            assertTrue(
                    avgCandP95Ms <= avgBaseP95Ms * 1.05,
                    "Candidate avg healthy p95 (" + avgCandP95Ms + "ms) must not regress vs baseline (" + avgBaseP95Ms
                            + "ms)");

            // =========================================================================
            // 2) Counterexample 1: Real BIZ_EXCEPTION over Dubbo TCP (0 retries, 0 budget consumed)
            //    Covers BOTH RpcException(BIZ_EXCEPTION) with code+cause AND checked BizDemoException
            // =========================================================================
            p1.reset();
            p2.reset();
            budgetManager.clear();
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.of(1000, 50));

            // 50 calls throwing RpcException(BIZ_EXCEPTION) with cause -> code and cause must be preserved
            p1.setSlowMode("BIZ_RPC_ERROR");
            p2.setSlowMode("BIZ_RPC_ERROR");
            for (int i = 0; i < 50; i++) {
                final String reqId = "biz-rpc-" + i;
                RpcException ex = assertThrows(RpcException.class, () -> invokeSlow(proxy, reqId));
                assertEquals(RpcException.BIZ_EXCEPTION, ex.getCode(), "BIZ_EXCEPTION code must be preserved");
                assertTrue(ex.isBiz(), "isBiz() must remain true");
                assertNotNull(ex.getCause(), "Original cause must be preserved on RpcException(BIZ_EXCEPTION)");
                assertTrue(
                        ex.getCause() instanceof IllegalStateException,
                        "Cause type must be preserved, got: " + ex.getCause());
                assertTrue(
                        ex.getCause().getMessage().contains("biz-cause:" + reqId),
                        "Cause message must be preserved, got: " + ex.getCause().getMessage());
            }

            // 50 calls throwing checked BizDemoException
            p1.setSlowMode("BIZ_ERROR");
            p2.setSlowMode("BIZ_ERROR");
            for (int i = 50; i < 100; i++) {
                final String reqId = "biz-chk-" + i;
                BizDemoException ex = assertThrows(BizDemoException.class, () -> invokeSlow(proxy, reqId));
                assertTrue(ex.getMessage().contains("biz-error:"));
            }

            ProviderStats bizP1 = p1.fetchStats();
            ProviderStats bizP2 = p2.fetchStats();
            assertEquals(100, sumValues(bizP1.slowReceived) + sumValues(bizP2.slowReceived));
            MethodRetryBudgetSnapshot bizSnap = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertNotNull(bizSnap);
            assertEquals(100L, bizSnap.getTotalFirstAttempts());
            assertEquals(0L, bizSnap.getTotalRetriesAllowed());
            assertEquals(0L, bizSnap.getTotalRetriesSuppressed());
            assertEquals(0L, bizSnap.getCurrentWindowRetriesUsed());
            assertEquals(100L, bizSnap.getTotalBizExceptions());

            // =========================================================================
            // 3) Counterexample 2: Concurrent cross-method failover isolation + online rule update
            // =========================================================================
            p1.reset();
            p2.reset();
            p1.setSlowMode("FAULT_SLOW");
            p2.setSlowMode("FAULT_SLOW");
            // Provider 1 fails healthyMethod while Provider 2 stays healthy -> healthyMethod MUST failover!
            p1.setHealthyMode("FAULT_SLOW");
            p2.setHealthyMode("HEALTHY");
            budgetManager.clear();
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.of(1000, 50));

            List<RetryBudgetDecision> ce2Decisions = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch slowSuppressedLatch = new CountDownLatch(1);
            Consumer<RetryBudgetDecision> ce2Listener = d -> {
                ce2Decisions.add(d);
                if ("slowMethod".equals(d.getMethodName())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED) {
                    slowSuppressedLatch.countDown();
                }
            };
            budgetManager.addDecisionListener(ce2Listener);

            ExecutorService ce2SlowPool = Executors.newFixedThreadPool(16);
            ExecutorService ce2HealthyPool = Executors.newFixedThreadPool(8);
            AtomicInteger ce2HealthyOk = new AtomicInteger();
            try {
                List<Future<?>> slowTasks = new ArrayList<>(120);
                for (int i = 0; i < 120; i++) {
                    final String id = "ce2-slow-" + i;
                    slowTasks.add(ce2SlowPool.submit(() -> {
                        try {
                            invokeSlow(proxy, id);
                        } catch (Exception ignored) {
                            // expected timeout
                        }
                    }));
                }

                // Launch healthyMethod concurrently as soon as slowMethod hits SUPPRESSED_BUDGET_EXHAUSTED
                // while slowMethod still has many failing calls in flight!
                assertTrue(
                        slowSuppressedLatch.await(20, TimeUnit.SECONDS),
                        "slowMethod must emit SUPPRESSED_BUDGET_EXHAUSTED during concurrent fault load");
                List<Future<?>> healthyTasks = new ArrayList<>(40);
                for (int i = 0; i < 40; i++) {
                    final String id = "ce2-healthy-" + i;
                    healthyTasks.add(ce2HealthyPool.submit(() -> {
                        String res = invokeHealthy(proxy, id);
                        assertTrue(res.startsWith("p2:healthy:"), "healthyMethod must failover to p2, got: " + res);
                        ce2HealthyOk.incrementAndGet();
                    }));
                }

                for (Future<?> f : healthyTasks) {
                    f.get(30, TimeUnit.SECONDS);
                }
                for (Future<?> f : slowTasks) {
                    f.get(30, TimeUnit.SECONDS);
                }
            } finally {
                ce2SlowPool.shutdownNow();
                ce2HealthyPool.shutdownNow();
                budgetManager.removeDecisionListener(ce2Listener);
            }

            long ce2SlowAllowed = ce2Decisions.stream()
                    .filter(d -> "slowMethod".equals(d.getMethodName())
                            && d.getOutcome() == RetryBudgetDecision.Outcome.ALLOWED)
                    .count();
            long ce2SlowSuppressed = ce2Decisions.stream()
                    .filter(d -> "slowMethod".equals(d.getMethodName())
                            && d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED)
                    .count();
            long ce2HealthyBypassed = ce2Decisions.stream()
                    .filter(d -> "healthyMethod".equals(d.getMethodName())
                            && d.getOutcome() == RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED)
                    .count();
            long ce2HealthySuppressed = ce2Decisions.stream()
                    .filter(d -> "healthyMethod".equals(d.getMethodName())
                            && d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED)
                    .count();

            assertEquals(50L, ce2SlowAllowed);
            assertTrue(ce2SlowSuppressed > 0L, "slowMethod must record SUPPRESSED_BUDGET_EXHAUSTED decisions");
            assertEquals(
                    50L, budgetManager.getSnapshot(serviceKey, "slowMethod").getCurrentWindowRetriesUsed());
            assertTrue(budgetManager.getSnapshot(serviceKey, "slowMethod").getCurrentWindowRetriesSuppressed() > 0L);

            assertEquals(40, ce2HealthyOk.get());
            MethodRetryBudgetSnapshot healthySnap = budgetManager.getSnapshot(serviceKey, "healthyMethod");
            assertNotNull(healthySnap);
            assertEquals(40L, healthySnap.getTotalFirstAttempts());
            assertTrue(healthySnap.getTotalRetriesAllowed() > 0L);
            assertTrue(ce2HealthyBypassed > 0L);
            assertEquals(0L, ce2HealthySuppressed);
            assertEquals(0L, healthySnap.getTotalRetriesSuppressed());

            // Online tighten slowMethod to 1000 -> 10 without restarting consumer
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.of(1000, 10));
            for (int i = 0; i < 10; i++) {
                final String id = "ce2-tight-" + i;
                assertThrows(RpcException.class, () -> invokeSlow(proxy, id));
            }
            MethodRetryBudgetSnapshot tightenedSnap = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertEquals(10, tightenedSnap.getActiveRule().getMaxRetries());
            assertEquals(10L, tightenedSnap.getCurrentWindowRetriesUsed());

            // Online disable slowMethod budget -> next failing call executes all 3 attempts (1 + 2 retries)
            p1.reset();
            p2.reset();
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.disabled());
            assertThrows(RpcException.class, () -> invokeSlow(proxy, "ce2-disabled-1"));
            Thread.sleep(150L);
            int disabledTotal = p1.fetchStats().slowReceived.getOrDefault("ce2-disabled-1", 0)
                    + p2.fetchStats().slowReceived.getOrDefault("ce2-disabled-1", 0);
            assertEquals(3, disabledTotal, "Disabling rule online must immediately restore full retries=2");

            // =========================================================================
            // 4) Counterexample 3: Window 1 healthy (0 used) -> Window 2 mixed failure/timeout/success
            //    strictly <= 50 retries (no carryover) with full per-requestId reconciliation BEFORE reset
            //    -> Window 3 recovery + deterministic P1->P2 failover
            // =========================================================================
            p1.reset();
            p2.reset();
            p1.setSlowMode("HEALTHY");
            p2.setSlowMode("HEALTHY");
            p1.setHealthyMode("HEALTHY");
            p2.setHealthyMode("HEALTHY");
            budgetManager.clear();
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.of(1000, 50));

            // Window 1: 1,000 healthy calls (0 retries used out of 50)
            for (int i = 0; i < 1000; i++) {
                assertTrue(invokeSlow(proxy, "w1-ok-" + i).contains(":ok:"));
            }
            MethodRetryBudgetSnapshot w1Snap = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertEquals(0L, w1Snap.getCurrentWindowId());
            assertEquals(1000L, w1Snap.getCurrentWindowFirstAttempts());
            assertEquals(0L, w1Snap.getCurrentWindowRetriesUsed());

            // Window 2: 1,000 mixed calls (334 slow timeout + 333 explicit failure + 333 fast ok)
            p1.reset();
            p2.reset();
            p1.setSlowMode("MIXED_FAULT_TIMEOUT");
            p2.setSlowMode("MIXED_FAULT_TIMEOUT");
            List<RetryBudgetDecision> w2Decisions = Collections.synchronizedList(new ArrayList<>());
            Consumer<RetryBudgetDecision> w2Listener = w2Decisions::add;
            budgetManager.addDecisionListener(w2Listener);
            List<String> w2RequestIds = new ArrayList<>(1000);
            ExecutorService w2Pool = Executors.newFixedThreadPool(32);
            try {
                List<Future<?>> w2Tasks = new ArrayList<>(1000);
                for (int i = 0; i < 1000; i++) {
                    final String reqId;
                    if (i % 3 == 0) {
                        reqId = "w2-slow-" + i;
                    } else if (i % 3 == 1) {
                        reqId = "w2-fail-" + i;
                    } else {
                        reqId = "w2-fast-" + i;
                    }
                    w2RequestIds.add(reqId);
                    w2Tasks.add(w2Pool.submit(() -> {
                        try {
                            invokeSlow(proxy, reqId);
                        } catch (Exception ignored) {
                            // slow-timeout and explicit-fail calls throw RpcException
                        }
                    }));
                }
                for (Future<?> f : w2Tasks) {
                    f.get(60, TimeUnit.SECONDS);
                }
            } finally {
                w2Pool.shutdownNow();
                budgetManager.removeDecisionListener(w2Listener);
            }
            Thread.sleep(350L);

            // Reconcile Window 2 decisions against BOTH providers PER requestId BEFORE resetting!
            ProviderStats w2P1 = p1.fetchStats();
            ProviderStats w2P2 = p2.fetchStats();
            Map<String, Integer> w2ProviderById = new HashMap<>(w2P1.slowReceived);
            for (Map.Entry<String, Integer> e : w2P2.slowReceived.entrySet()) {
                w2ProviderById.merge(e.getKey(), e.getValue(), Integer::sum);
            }
            Set<String> w2ProviderCompletedTimedOut = new HashSet<>(w2P1.slowCompletedAfterSleep);
            w2ProviderCompletedTimedOut.addAll(w2P2.slowCompletedAfterSleep);

            Map<String, Integer> w2FirstById = new HashMap<>();
            Map<String, Integer> w2RetryById = new HashMap<>();
            Set<String> w2TimedOutIds = new HashSet<>();
            long w2AllowedTotal = 0L;
            long w2SuppressedTotal = 0L;
            for (RetryBudgetDecision d : w2Decisions) {
                if (!"slowMethod".equals(d.getMethodName()) || d.getRequestId() == null) {
                    continue;
                }
                if (d.getOutcome() == RetryBudgetDecision.Outcome.FIRST_ATTEMPT) {
                    w2FirstById.merge(d.getRequestId(), 1, Integer::sum);
                } else if (d.getOutcome() == RetryBudgetDecision.Outcome.ALLOWED) {
                    w2RetryById.merge(d.getRequestId(), 1, Integer::sum);
                    w2AllowedTotal++;
                } else if (d.getOutcome() == RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED) {
                    w2SuppressedTotal++;
                } else if (d.getOutcome() == RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME) {
                    w2TimedOutIds.add(d.getRequestId());
                }
            }

            assertEquals(50L, w2AllowedTotal, "Window 2 must allow strictly 50 retries with zero carryover");
            assertTrue(w2SuppressedTotal > 0L, "Window 2 must suppress excess retries");
            for (String reqId : w2RequestIds) {
                int first = w2FirstById.getOrDefault(reqId, 0);
                int retries = w2RetryById.getOrDefault(reqId, 0);
                int providerCount = w2ProviderById.getOrDefault(reqId, 0);
                assertEquals(1, first, "w2: missing FIRST_ATTEMPT for " + reqId);
                assertEquals(first + retries, providerCount, "w2: consumer/provider mismatch for " + reqId);
                if (reqId.contains("-slow-")) {
                    assertTrue(w2TimedOutIds.contains(reqId), "w2: missing TIMEOUT_UNKNOWN_OUTCOME for " + reqId);
                    assertTrue(
                            w2ProviderCompletedTimedOut.contains(reqId),
                            "w2: provider did not complete timed-out " + reqId);
                } else if (reqId.contains("-fail-")) {
                    assertFalse(
                            w2TimedOutIds.contains(reqId),
                            "w2: explicit failure must NOT be classified as timeout: " + reqId);
                } else {
                    assertEquals(0, retries, "w2: fast ok request must have 0 retries: " + reqId);
                    assertFalse(w2TimedOutIds.contains(reqId), "w2: fast ok must NOT be timed out: " + reqId);
                }
            }

            MethodRetryBudgetSnapshot w2Snap = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertEquals(1L, w2Snap.getCurrentWindowId());
            assertEquals(1000L, w2Snap.getCurrentWindowFirstAttempts());
            assertEquals(50L, w2Snap.getCurrentWindowRetriesUsed());
            assertTrue(w2Snap.getTotalTimedOutUnknownOutcome() >= 334L);

            // Window 3: Recovery — zero residual occupied quota + deterministic P1->P2 failover
            p1.reset();
            p2.reset();
            p1.setSlowMode("HEALTHY");
            p2.setSlowMode("HEALTHY");

            // Align RoundRobin so the next call hits p1 first (start of window 2)
            // First send 1 call to roll into window 2 and observe which provider handled it
            String probeRes = invokeSlow(proxy, "w3-probe-0");
            assertTrue(probeRes.contains(":ok:"));
            if (probeRes.startsWith("p1:")) {
                // Next RR call goes to p2; consume it so the following call hits p1 first
                String probeRes2 = invokeSlow(proxy, "w3-probe-1");
                assertTrue(probeRes2.startsWith("p2:ok:"));
            }
            MethodRetryBudgetSnapshot w3PreFailover = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertEquals(2L, w3PreFailover.getCurrentWindowId());
            assertEquals(
                    0L,
                    w3PreFailover.getCurrentWindowRetriesUsed(),
                    "Recovery window must start with 0 occupied quota");

            // Set ONLY p1 to fail "recover-failover-1"; p2 remains HEALTHY
            p1.setSlowMode("FAIL_ID:recover-failover-1");
            String failoverRes = invokeSlow(proxy, "recover-failover-1");
            assertEquals("p2:ok:recover-failover-1", failoverRes);
            Thread.sleep(150L);

            ProviderStats recP1 = p1.fetchStats();
            ProviderStats recP2 = p2.fetchStats();
            assertEquals(
                    1,
                    recP1.slowReceived.getOrDefault("recover-failover-1", 0),
                    "Provider 1 must have received recover-failover-1 exactly once");
            assertEquals(
                    1,
                    recP2.slowReceived.getOrDefault("recover-failover-1", 0),
                    "Provider 2 must have received recover-failover-1 exactly once via failover retry");
            MethodRetryBudgetSnapshot afterFailover = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertEquals(1L, afterFailover.getCurrentWindowRetriesUsed());
        } finally {
            reference.destroy();
            consumerFramework.destroy();
            p1.stop();
            p2.stop();
        }
    }

    private static List<WorkloadOp> buildFixedSequence(int slowCount, int healthyCount) {
        List<WorkloadOp> ops = new ArrayList<>(slowCount + healthyCount);
        int slowIdx = 0;
        int healthyIdx = 0;
        while (slowIdx < slowCount || healthyIdx < healthyCount) {
            for (int k = 0; k < 2 && slowIdx < slowCount; k++) {
                ops.add(new WorkloadOp(true, "seq-slow-" + slowIdx++));
            }
            if (healthyIdx < healthyCount) {
                ops.add(new WorkloadOp(false, "seq-healthy-" + healthyIdx++));
            }
        }
        return Collections.unmodifiableList(ops);
    }

    private RealRunReport runFixedSequence(
            BudgetBenchService proxy,
            RetryBudgetManager budgetManager,
            ProviderProcess p1,
            ProviderProcess p2,
            String serviceKey,
            List<WorkloadOp> sequence,
            boolean enableBudget)
            throws Exception {
        p1.reset();
        p2.reset();
        budgetManager.clear();
        if (enableBudget) {
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.of(1000, 50));
        }

        List<RetryBudgetDecision> decisions = Collections.synchronizedList(new ArrayList<>());
        Consumer<RetryBudgetDecision> listener = decisions::add;
        budgetManager.addDecisionListener(listener);

        ExecutorService pool = Executors.newFixedThreadPool(32);
        AtomicInteger slowFailures = new AtomicInteger();
        AtomicInteger healthySuccess = new AtomicInteger();
        AtomicInteger healthyFailures = new AtomicInteger();
        int slowCount = (int) sequence.stream().filter(op -> op.slow).count();
        int healthyCount = sequence.size() - slowCount;
        List<Long> healthyEndToEndLatencies = Collections.synchronizedList(new ArrayList<>(healthyCount));
        AtomicLong firstHealthySubmit = new AtomicLong(Long.MAX_VALUE);
        AtomicLong lastHealthyDone = new AtomicLong(0L);

        try {
            List<Future<?>> futures = new ArrayList<>(sequence.size());
            for (WorkloadOp op : sequence) {
                if (op.slow) {
                    futures.add(pool.submit(() -> {
                        try {
                            invokeSlow(proxy, op.requestId);
                        } catch (Exception e) {
                            slowFailures.incrementAndGet();
                        }
                    }));
                } else {
                    final long submitNanos = System.nanoTime();
                    firstHealthySubmit.accumulateAndGet(submitNanos, Math::min);
                    futures.add(pool.submit(() -> {
                        try {
                            String res = invokeHealthy(proxy, op.requestId);
                            if (res != null && res.contains(":healthy:")) {
                                healthySuccess.incrementAndGet();
                            }
                        } catch (Exception e) {
                            healthyFailures.incrementAndGet();
                        } finally {
                            long doneNanos = System.nanoTime();
                            lastHealthyDone.accumulateAndGet(doneNanos, Math::max);
                            healthyEndToEndLatencies.add(doneNanos - submitNanos);
                        }
                    }));
                }
            }
            for (Future<?> f : futures) {
                f.get(90, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
            budgetManager.removeDecisionListener(listener);
        }

        // Wait for remote provider threads to finish their 140ms sleep before fetching exact per-ID stats
        Thread.sleep(350L);
        ProviderStats stats1 = p1.fetchStats();
        ProviderStats stats2 = p2.fetchStats();

        Collections.sort(healthyEndToEndLatencies);
        long p95 = healthyEndToEndLatencies.isEmpty()
                ? 0L
                : healthyEndToEndLatencies.get((int) Math.min(
                        healthyEndToEndLatencies.size() - 1, Math.ceil(healthyEndToEndLatencies.size() * 0.95) - 1));
        long healthySpanNanos = Math.max(1L, lastHealthyDone.get() - firstHealthySubmit.get());
        double healthyTps = healthySuccess.get() * 1_000_000_000.0 / healthySpanNanos;

        Map<String, Integer> consumerFirstById = new HashMap<>();
        Map<String, Integer> consumerRetryById = new HashMap<>();
        Set<String> consumerTimedOutIds = new HashSet<>();
        long consumerFirstTotal = 0L;
        long consumerRetryTotal = 0L;
        long consumerTimedOutTotal = 0L;
        for (RetryBudgetDecision d : decisions) {
            if (!"slowMethod".equals(d.getMethodName()) || d.getRequestId() == null) {
                continue;
            }
            if (d.getOutcome() == RetryBudgetDecision.Outcome.FIRST_ATTEMPT) {
                consumerFirstById.merge(d.getRequestId(), 1, Integer::sum);
                consumerFirstTotal++;
            } else if (d.getOutcome() == RetryBudgetDecision.Outcome.ALLOWED
                    || d.getOutcome() == RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED) {
                consumerRetryById.merge(d.getRequestId(), 1, Integer::sum);
                consumerRetryTotal++;
            } else if (d.getOutcome() == RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME) {
                consumerTimedOutIds.add(d.getRequestId());
                consumerTimedOutTotal++;
            }
        }

        Map<String, Integer> providerSlowById = new HashMap<>(stats1.slowReceived);
        for (Map.Entry<String, Integer> e : stats2.slowReceived.entrySet()) {
            providerSlowById.merge(e.getKey(), e.getValue(), Integer::sum);
        }
        Set<String> providerCompletedTimedOut = new HashSet<>(stats1.slowCompletedAfterSleep);
        providerCompletedTimedOut.addAll(stats2.slowCompletedAfterSleep);

        int providerTotal = sumValues(providerSlowById);
        double extraRatio = (providerTotal - slowCount) / (double) slowCount;

        return new RealRunReport(
                "seq",
                consumerFirstTotal,
                consumerRetryTotal,
                consumerTimedOutTotal,
                slowFailures.get() / (double) slowCount,
                extraRatio,
                healthySuccess.get(),
                healthyFailures.get(),
                healthyTps,
                p95,
                consumerFirstById,
                consumerRetryById,
                consumerTimedOutIds,
                providerSlowById,
                providerCompletedTimedOut);
    }

    private static final class WorkloadOp {
        final boolean slow;
        final String requestId;

        WorkloadOp(boolean slow, String requestId) {
            this.slow = slow;
            this.requestId = requestId;
        }
    }

    private static void assertPerRequestIdReconciliation(String label, RealRunReport report, int slowCount) {
        for (int i = 0; i < slowCount; i++) {
            String reqId = report.prefix + "-slow-" + i;
            int consumerFirst = report.consumerFirstById.getOrDefault(reqId, 0);
            int consumerRetries = report.consumerRetryById.getOrDefault(reqId, 0);
            int providerTotal = report.providerSlowById.getOrDefault(reqId, 0);
            assertEquals(1, consumerFirst, label + ": missing FIRST_ATTEMPT for " + reqId);
            assertEquals(
                    consumerFirst + consumerRetries, providerTotal, label + ": per-requestId mismatch for " + reqId);
            assertTrue(
                    report.consumerTimedOutIds.contains(reqId),
                    label + ": missing TIMEOUT_UNKNOWN_OUTCOME for " + reqId);
            assertTrue(
                    report.providerCompletedTimedOut.contains(reqId),
                    label + ": remote provider did not complete timed-out request " + reqId);
        }
    }

    private static String invokeSlow(BudgetBenchService proxy, String requestId) throws BizDemoException {
        RpcContext.getClientAttachment().setAttachment(RETRY_BUDGET_REQUEST_ID_KEY, requestId);
        try {
            return proxy.slowMethod(requestId);
        } finally {
            RpcContext.getClientAttachment().removeAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
        }
    }

    private static String invokeHealthy(BudgetBenchService proxy, String requestId) {
        RpcContext.getClientAttachment().setAttachment(RETRY_BUDGET_REQUEST_ID_KEY, requestId);
        try {
            return proxy.healthyMethod(requestId);
        } finally {
            RpcContext.getClientAttachment().removeAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
        }
    }

    private static ReferenceConfig<BudgetBenchService> buildConsumer(
            ApplicationModel consumerApp, int port1, int port2) {
        ApplicationConfig appConfig = new ApplicationConfig("budget-consumer");
        appConfig.setQosEnable(false);
        consumerApp.getApplicationConfigManager().setApplication(appConfig);

        ReferenceConfig<BudgetBenchService> ref = new ReferenceConfig<>();
        ref.setScopeModel(consumerApp.getDefaultModule());
        ref.setRegistry(new RegistryConfig(RegistryConfig.NO_AVAILABLE));
        ref.setInterface(BudgetBenchService.class);
        ref.setScope("remote");
        ref.setLoadbalance("roundrobin");
        ref.setRetries(2);
        ref.setTimeout(75);
        ref.setUrl("dubbo://127.0.0.1:" + port1 + "/" + BudgetBenchService.class.getName()
                + "?serialization=hessian2&prefer.serialization=hessian2;dubbo://127.0.0.1:" + port2 + "/"
                + BudgetBenchService.class.getName() + "?serialization=hessian2&prefer.serialization=hessian2");
        return ref;
    }

    private static ProviderProcess startProviderProcess(String providerId, int dubboPort, int controlPort)
            throws IOException {
        String javaBin = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb = new ProcessBuilder(
                javaBin,
                "-Xmx256m",
                "-Ddubbo.application.qos-enable=false",
                "-cp",
                classpath,
                RealBudgetProviderMain.class.getName(),
                providerId,
                String.valueOf(dubboPort),
                String.valueOf(controlPort));
        File devNull = new File(System.getProperty("os.name").toLowerCase().contains("win") ? "NUL" : "/dev/null");
        pb.redirectOutput(devNull);
        pb.redirectError(devNull);
        Process process = pb.start();
        return new ProviderProcess(providerId, controlPort, process);
    }

    private static int sumValues(Map<String, Integer> map) {
        int sum = 0;
        for (int v : map.values()) {
            sum += v;
        }
        return sum;
    }

    private static final class ProviderProcess {
        private final String providerId;
        private final int controlPort;
        private final Process process;

        ProviderProcess(String providerId, int controlPort, Process process) {
            this.providerId = providerId;
            this.controlPort = controlPort;
            this.process = process;
        }

        void waitUntilReady() throws Exception {
            long deadline = System.currentTimeMillis() + 30_000L;
            while (System.currentTimeMillis() < deadline) {
                if (!process.isAlive()) {
                    throw new IllegalStateException("Provider process " + providerId + " exited early");
                }
                try {
                    if ("PONG".equals(sendCommand("PING"))) {
                        return;
                    }
                } catch (IOException ignored) {
                    Thread.sleep(100L);
                }
            }
            throw new IllegalStateException("Timed out waiting for provider process " + providerId);
        }

        void setSlowMode(String mode) throws IOException {
            assertEquals("OK", sendCommand("SLOW_MODE " + mode));
        }

        void setHealthyMode(String mode) throws IOException {
            assertEquals("OK", sendCommand("HEALTHY_MODE " + mode));
        }

        void reset() throws IOException {
            assertEquals("OK", sendCommand("RESET"));
        }

        ProviderStats fetchStats() throws IOException {
            Map<String, Integer> slow = new HashMap<>();
            Map<String, Integer> healthy = new HashMap<>();
            Set<String> completed = new HashSet<>();
            try (Socket socket = new Socket("127.0.0.1", controlPort);
                    BufferedWriter writer = new BufferedWriter(
                            new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                    BufferedReader reader = new BufferedReader(
                            new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
                writer.write("STATS\n");
                writer.flush();
                String line;
                while ((line = reader.readLine()) != null && !"END".equals(line)) {
                    String[] parts = line.split(" ");
                    if ("SLOW".equals(parts[0]) && parts.length == 3) {
                        slow.put(parts[1], Integer.parseInt(parts[2]));
                    } else if ("HEALTHY".equals(parts[0]) && parts.length == 3) {
                        healthy.put(parts[1], Integer.parseInt(parts[2]));
                    } else if ("TIMED_OUT_COMPLETED".equals(parts[0]) && parts.length == 2) {
                        completed.add(parts[1]);
                    }
                }
            }
            return new ProviderStats(slow, healthy, completed);
        }

        void stop() {
            try {
                sendCommand("STOP");
            } catch (IOException ignored) {
                // ignore if already stopped
            }
            try {
                if (!process.waitFor(5, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }

        private String sendCommand(String command) throws IOException {
            try (Socket socket = new Socket("127.0.0.1", controlPort);
                    BufferedWriter writer = new BufferedWriter(
                            new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
                    BufferedReader reader = new BufferedReader(
                            new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
                writer.write(command + "\n");
                writer.flush();
                return reader.readLine();
            }
        }
    }

    private static final class ProviderStats {
        final Map<String, Integer> slowReceived;
        final Map<String, Integer> healthyReceived;
        final Set<String> slowCompletedAfterSleep;

        ProviderStats(
                Map<String, Integer> slowReceived,
                Map<String, Integer> healthyReceived,
                Set<String> slowCompletedAfterSleep) {
            this.slowReceived = slowReceived;
            this.healthyReceived = healthyReceived;
            this.slowCompletedAfterSleep = slowCompletedAfterSleep;
        }
    }

    private static final class RealRunReport {
        final String prefix;
        final long consumerSlowFirstAttempts;
        final long consumerSlowAllowedRetries;
        final long consumerSlowTimedOutUnknown;
        final double slowFailureRate;
        final double providerExtraTrafficRatio;
        final int healthySuccessCount;
        final int healthyFailureCount;
        final double healthyThroughputOpsPerSec;
        final long healthyP95Nanos;
        final Map<String, Integer> consumerFirstById;
        final Map<String, Integer> consumerRetryById;
        final Set<String> consumerTimedOutIds;
        final Map<String, Integer> providerSlowById;
        final Set<String> providerCompletedTimedOut;

        RealRunReport(
                String prefix,
                long consumerSlowFirstAttempts,
                long consumerSlowAllowedRetries,
                long consumerSlowTimedOutUnknown,
                double slowFailureRate,
                double providerExtraTrafficRatio,
                int healthySuccessCount,
                int healthyFailureCount,
                double healthyThroughputOpsPerSec,
                long healthyP95Nanos,
                Map<String, Integer> consumerFirstById,
                Map<String, Integer> consumerRetryById,
                Set<String> consumerTimedOutIds,
                Map<String, Integer> providerSlowById,
                Set<String> providerCompletedTimedOut) {
            this.prefix = prefix;
            this.consumerSlowFirstAttempts = consumerSlowFirstAttempts;
            this.consumerSlowAllowedRetries = consumerSlowAllowedRetries;
            this.consumerSlowTimedOutUnknown = consumerSlowTimedOutUnknown;
            this.slowFailureRate = slowFailureRate;
            this.providerExtraTrafficRatio = providerExtraTrafficRatio;
            this.healthySuccessCount = healthySuccessCount;
            this.healthyFailureCount = healthyFailureCount;
            this.healthyThroughputOpsPerSec = healthyThroughputOpsPerSec;
            this.healthyP95Nanos = healthyP95Nanos;
            this.consumerFirstById = consumerFirstById;
            this.consumerRetryById = consumerRetryById;
            this.consumerTimedOutIds = consumerTimedOutIds;
            this.providerSlowById = providerSlowById;
            this.providerCompletedTimedOut = providerCompletedTimedOut;
        }
    }
}
