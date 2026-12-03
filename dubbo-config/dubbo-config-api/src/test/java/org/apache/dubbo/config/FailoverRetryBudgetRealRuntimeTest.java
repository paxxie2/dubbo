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
import org.apache.dubbo.rpc.RpcContext;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.support.budget.MethodRetryBudgetSnapshot;
import org.apache.dubbo.rpc.cluster.support.budget.RetryBudgetDecision;
import org.apache.dubbo.rpc.cluster.support.budget.RetryBudgetManager;
import org.apache.dubbo.rpc.cluster.support.budget.RetryBudgetRule;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.FrameworkModel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import static org.apache.dubbo.rpc.cluster.Constants.RETRY_BUDGET_REQUEST_ID_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Real-runtime Dubbo TCP (Netty) acceptance test with 1 real consumer and 2 real providers:
 * - Interleaves baseline vs candidate on the same request batch over fixed resources
 * - Enforces 1,000 first attempts -> max 50 retries (no carryover)
 * - Reconciles consumer-side RetryBudgetDecision logs against dual-provider received request IDs
 * - Separately accounts for real read timeouts where remote providers continue executing
 * - Verifies healthyMethod throughput/p95 isolation and deterministic post-recovery failover
 */
class FailoverRetryBudgetRealRuntimeTest {

    public interface BudgetBenchService {
        String slowMethod(String requestId);

        String healthyMethod(String requestId);
    }

    private static final class BenchProviderImpl implements BudgetBenchService {
        private final String providerId;
        private final AtomicReference<String> mode;
        private final AtomicBoolean failNextRecoveryCall;
        private final ConcurrentHashMap<String, AtomicInteger> slowReceivedById = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicInteger> healthyReceivedById = new ConcurrentHashMap<>();
        private final Set<String> slowCompletedAfterSleep = ConcurrentHashMap.newKeySet();

        BenchProviderImpl(String providerId, AtomicReference<String> mode, AtomicBoolean failNextRecoveryCall) {
            this.providerId = providerId;
            this.mode = mode;
            this.failNextRecoveryCall = failNextRecoveryCall;
        }

        @Override
        public String slowMethod(String requestId) {
            slowReceivedById
                    .computeIfAbsent(requestId, k -> new AtomicInteger())
                    .incrementAndGet();
            String currentMode = mode.get();
            if ("FAULT_SLOW".equals(currentMode)) {
                // Sleep past the consumer's 45ms timeout so the consumer genuinely experiences
                // a real Netty TIMEOUT_EXCEPTION while this remote provider continues executing.
                try {
                    Thread.sleep(85L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                slowCompletedAfterSleep.add(requestId);
                return providerId + ":slow-late:" + requestId;
            }
            if ("RECOVERY_ONE_FAIL".equals(currentMode) && failNextRecoveryCall.compareAndSet(true, false)) {
                try {
                    Thread.sleep(85L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return providerId + ":recovery-late:" + requestId;
            }
            return providerId + ":ok:" + requestId;
        }

        @Override
        public String healthyMethod(String requestId) {
            healthyReceivedById
                    .computeIfAbsent(requestId, k -> new AtomicInteger())
                    .incrementAndGet();
            return providerId + ":healthy:" + requestId;
        }

        void resetCounters() {
            slowReceivedById.clear();
            healthyReceivedById.clear();
            slowCompletedAfterSleep.clear();
        }
    }

    @Test
    void testRealDualProviderInterleavedBaselineVsCandidateAndRecovery() throws Exception {
        FrameworkModel frameworkModel = new FrameworkModel();
        int port1 = NetUtils.getAvailablePort(20890);
        int port2 = NetUtils.getAvailablePort(port1 + 1);

        AtomicReference<String> mode = new AtomicReference<>("FAULT_SLOW");
        AtomicBoolean failNextRecoveryCall = new AtomicBoolean(false);
        BenchProviderImpl providerImpl1 = new BenchProviderImpl("p1", mode, failNextRecoveryCall);
        BenchProviderImpl providerImpl2 = new BenchProviderImpl("p2", mode, failNextRecoveryCall);

        ApplicationModel provider1App = frameworkModel.newApplication();
        ApplicationModel provider2App = frameworkModel.newApplication();
        ApplicationModel consumerApp = frameworkModel.newApplication();

        ServiceConfig<BudgetBenchService> service1 = exportProvider(provider1App, "provider-1", port1, providerImpl1);
        ServiceConfig<BudgetBenchService> service2 = exportProvider(provider2App, "provider-2", port2, providerImpl2);
        ReferenceConfig<BudgetBenchService> reference = buildConsumer(consumerApp, port1, port2);

        try {
            BudgetBenchService proxy = reference.get();
            RetryBudgetManager budgetManager = RetryBudgetManager.get(consumerApp);
            String serviceKey = BudgetBenchService.class.getName();

            // Warm up connections to both providers
            mode.set("HEALTHY");
            for (int i = 0; i < 10; i++) {
                proxy.healthyMethod("warmup-" + i);
            }
            providerImpl1.resetCounters();
            providerImpl2.resetCounters();

            // Interleaved run on fixed 40-thread pool over the same batch size (1,000 slow + 400 healthy):
            // 1) Baseline (budget disabled)
            mode.set("FAULT_SLOW");
            budgetManager.clear();
            RealRunReport baseline = runRealBatch(proxy, budgetManager, providerImpl1, providerImpl2, 1000, 400);

            // 2) Candidate (budget = 1,000 first attempts -> max 50 retries, no carryover)
            providerImpl1.resetCounters();
            providerImpl2.resetCounters();
            budgetManager.clear();
            budgetManager.setRule(serviceKey, "slowMethod", RetryBudgetRule.of(1000, 50));
            RealRunReport candidate = runRealBatch(proxy, budgetManager, providerImpl1, providerImpl2, 1000, 400);

            // Wait briefly for in-flight remote provider threads to finish their 85ms sleep for full reconciliation
            Thread.sleep(200L);

            // Verify retry amplification cap (1,000 first attempts -> strictly 50 retries)
            assertEquals(1000, candidate.consumerSlowFirstAttempts);
            assertEquals(50, candidate.consumerSlowAllowedRetries);
            assertTrue(
                    baseline.consumerSlowAllowedRetries >= 1500,
                    "Baseline with retries=2 should amplify retries sharply, got: "
                            + baseline.consumerSlowAllowedRetries);
            assertTrue(
                    candidate.slowFailureRate > 0.9,
                    "Expected high failure rate during slow fault window, got: " + candidate.slowFailureRate);

            // Verify consumer-side vs dual-provider-side reconciliation by requestId
            int candidateProviderSlowTotal = sumCounts(providerImpl1.slowReceivedById, providerImpl2.slowReceivedById);
            assertEquals(
                    candidate.consumerSlowFirstAttempts + candidate.consumerSlowAllowedRetries,
                    candidateProviderSlowTotal,
                    "Consumer attempts (first + allowed retries) must reconcile with dual-provider received total");

            // Timed-out unknown-outcome requests are separately accounted and confirmed executed on remote providers
            assertTrue(
                    candidate.consumerSlowTimedOutUnknown >= 1000,
                    "Timed-out unknown-outcome attempts must be separately tracked, got: "
                            + candidate.consumerSlowTimedOutUnknown);
            int remoteCompletedTimedOut =
                    unionSize(providerImpl1.slowCompletedAfterSleep, providerImpl2.slowCompletedAfterSleep);
            assertEquals(
                    1000, remoteCompletedTimedOut, "Remote providers continued executing all 1,000 timed-out requests");

            // Verify healthyMethod isolation: 100% success, better throughput & lower/bounded p95 vs baseline
            assertEquals(400, candidate.healthySuccessCount);
            assertEquals(0, candidate.healthyFailureCount);
            assertTrue(
                    candidate.healthyThroughputOpsPerSec > baseline.healthyThroughputOpsPerSec,
                    "Candidate healthyMethod TPS (" + candidate.healthyThroughputOpsPerSec
                            + ") should exceed baseline TPS (" + baseline.healthyThroughputOpsPerSec + ")");
            assertTrue(
                    candidate.healthyP95Nanos <= baseline.healthyP95Nanos,
                    "Candidate healthyMethod p95 (" + candidate.healthyP95Nanos
                            + "ns) should not be worse than baseline p95 (" + baseline.healthyP95Nanos + "ns)");

            // Recovery phase: restore normal load -> new window starts with 0 residual occupied quota,
            // and a deterministic single-provider timeout retries cleanly to the second provider.
            mode.set("HEALTHY");
            for (int i = 0; i < 1000; i++) {
                String res = invokeWithRequestId(proxy, true, "recover-w1-" + i);
                assertTrue(res.contains(":ok:"));
            }
            MethodRetryBudgetSnapshot afterHealthyWindow = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertNotNull(afterHealthyWindow);
            assertEquals(1L, afterHealthyWindow.getCurrentWindowId());
            assertEquals(1000L, afterHealthyWindow.getCurrentWindowFirstAttempts());
            assertEquals(0L, afterHealthyWindow.getCurrentWindowRetriesUsed());

            // Deterministic failover in window 2: first selected provider times out once, retry succeeds on the other
            mode.set("RECOVERY_ONE_FAIL");
            failNextRecoveryCall.set(true);
            String failoverRes = invokeWithRequestId(proxy, true, "recover-failover-1");
            assertTrue(failoverRes.contains(":ok:"), "Expected retry failover to succeed, got: " + failoverRes);
            MethodRetryBudgetSnapshot afterFailover = budgetManager.getSnapshot(serviceKey, "slowMethod");
            assertEquals(2L, afterFailover.getCurrentWindowId());
            assertEquals(1L, afterFailover.getCurrentWindowFirstAttempts());
            assertEquals(1L, afterFailover.getCurrentWindowRetriesUsed());
        } finally {
            reference.destroy();
            service1.unexport();
            service2.unexport();
            frameworkModel.destroy();
        }
    }

    private RealRunReport runRealBatch(
            BudgetBenchService proxy,
            RetryBudgetManager budgetManager,
            BenchProviderImpl p1,
            BenchProviderImpl p2,
            int slowCount,
            int healthyCount)
            throws Exception {
        List<RetryBudgetDecision> decisions = Collections.synchronizedList(new ArrayList<>());
        budgetManager.addDecisionListener(decisions::add);

        ExecutorService pool = Executors.newFixedThreadPool(40);
        AtomicInteger slowFailures = new AtomicInteger();
        AtomicInteger healthySuccess = new AtomicInteger();
        AtomicInteger healthyFailures = new AtomicInteger();
        List<Long> healthyLatencies = Collections.synchronizedList(new ArrayList<>(healthyCount));

        long startNanos = System.nanoTime();
        List<Future<?>> futures = new ArrayList<>(slowCount + healthyCount);
        for (int i = 0; i < slowCount; i++) {
            final String reqId = "slow-" + i;
            futures.add(pool.submit(() -> {
                try {
                    invokeWithRequestId(proxy, true, reqId);
                } catch (RpcException e) {
                    slowFailures.incrementAndGet();
                }
            }));
        }
        for (int i = 0; i < healthyCount; i++) {
            final String reqId = "healthy-" + i;
            futures.add(pool.submit(() -> {
                long t0 = System.nanoTime();
                try {
                    String res = invokeWithRequestId(proxy, false, reqId);
                    if (res != null && res.contains(":healthy:")) {
                        healthySuccess.incrementAndGet();
                    }
                } catch (RpcException e) {
                    healthyFailures.incrementAndGet();
                } finally {
                    healthyLatencies.add(System.nanoTime() - t0);
                }
            }));
        }
        for (Future<?> f : futures) {
            f.get(60, TimeUnit.SECONDS);
        }
        long elapsedNanos = Math.max(1L, System.nanoTime() - startNanos);
        pool.shutdownNow();
        budgetManager.removeDecisionListener(decisions::add);

        Collections.sort(healthyLatencies);
        long p95 = healthyLatencies.isEmpty()
                ? 0L
                : healthyLatencies.get(
                        (int) Math.min(healthyLatencies.size() - 1, Math.ceil(healthyLatencies.size() * 0.95) - 1));
        double healthyTps = healthySuccess.get() * 1_000_000_000.0 / elapsedNanos;

        long consumerFirst = decisions.stream()
                .filter(d -> "slowMethod".equals(d.getMethodName())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.FIRST_ATTEMPT)
                .count();
        long consumerAllowedRetries = decisions.stream()
                .filter(d -> "slowMethod".equals(d.getMethodName())
                        && (d.getOutcome() == RetryBudgetDecision.Outcome.ALLOWED
                                || d.getOutcome() == RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED))
                .count();
        long consumerTimedOutUnknown = decisions.stream()
                .filter(d -> "slowMethod".equals(d.getMethodName())
                        && d.getOutcome() == RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME)
                .count();

        return new RealRunReport(
                consumerFirst,
                consumerAllowedRetries,
                consumerTimedOutUnknown,
                slowFailures.get() / (double) slowCount,
                healthySuccess.get(),
                healthyFailures.get(),
                healthyTps,
                p95);
    }

    private static String invokeWithRequestId(BudgetBenchService proxy, boolean slow, String requestId) {
        RpcContext.getClientAttachment().setAttachment(RETRY_BUDGET_REQUEST_ID_KEY, requestId);
        try {
            return slow ? proxy.slowMethod(requestId) : proxy.healthyMethod(requestId);
        } finally {
            RpcContext.getClientAttachment().removeAttachment(RETRY_BUDGET_REQUEST_ID_KEY);
        }
    }

    private static ServiceConfig<BudgetBenchService> exportProvider(
            ApplicationModel appModel, String appName, int port, BudgetBenchService impl) {
        ApplicationConfig appConfig = new ApplicationConfig(appName);
        appConfig.setQosEnable(false);
        appModel.getApplicationConfigManager().setApplication(appConfig);

        ProtocolConfig protocol = new ProtocolConfig("dubbo", port);
        protocol.setThreads(120);
        RegistryConfig registry = new RegistryConfig(RegistryConfig.NO_AVAILABLE);

        ServiceConfig<BudgetBenchService> service = new ServiceConfig<>();
        service.setScopeModel(appModel.getDefaultModule());
        service.setRegistry(registry);
        service.setProtocol(protocol);
        service.setInterface(BudgetBenchService.class);
        service.setRef(impl);
        service.export();
        return service;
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
        ref.setTimeout(45);
        ref.setUrl("dubbo://127.0.0.1:" + port1 + "/" + BudgetBenchService.class.getName() + ";dubbo://127.0.0.1:"
                + port2 + "/" + BudgetBenchService.class.getName());
        return ref;
    }

    private static int sumCounts(Map<String, AtomicInteger> m1, Map<String, AtomicInteger> m2) {
        int sum = 0;
        for (AtomicInteger v : m1.values()) {
            sum += v.get();
        }
        for (AtomicInteger v : m2.values()) {
            sum += v.get();
        }
        return sum;
    }

    private static int unionSize(Set<String> s1, Set<String> s2) {
        Set<String> union = ConcurrentHashMap.newKeySet();
        union.addAll(s1);
        union.addAll(s2);
        return union.size();
    }

    private static final class RealRunReport {
        final long consumerSlowFirstAttempts;
        final long consumerSlowAllowedRetries;
        final long consumerSlowTimedOutUnknown;
        final double slowFailureRate;
        final int healthySuccessCount;
        final int healthyFailureCount;
        final double healthyThroughputOpsPerSec;
        final long healthyP95Nanos;

        RealRunReport(
                long consumerSlowFirstAttempts,
                long consumerSlowAllowedRetries,
                long consumerSlowTimedOutUnknown,
                double slowFailureRate,
                int healthySuccessCount,
                int healthyFailureCount,
                double healthyThroughputOpsPerSec,
                long healthyP95Nanos) {
            this.consumerSlowFirstAttempts = consumerSlowFirstAttempts;
            this.consumerSlowAllowedRetries = consumerSlowAllowedRetries;
            this.consumerSlowTimedOutUnknown = consumerSlowTimedOutUnknown;
            this.slowFailureRate = slowFailureRate;
            this.healthySuccessCount = healthySuccessCount;
            this.healthyFailureCount = healthyFailureCount;
            this.healthyThroughputOpsPerSec = healthyThroughputOpsPerSec;
            this.healthyP95Nanos = healthyP95Nanos;
        }
    }
}
