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

import org.apache.dubbo.rpc.RpcException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.WeakHashMap;
import java.util.function.Supplier;

/**
 * Thread-safe, per-method shared retry budget tracker within a single consumer process.
 * Enforces discrete complete windows of {@code windowSize} first attempts with at most
 * {@code maxRetries} retries admitted in the current window and strictly zero carryover across windows.
 * Rule resolution executes inside the tracker lock so concurrent callers cannot race and revert online updates.
 */
public final class MethodRetryBudget {

    private static final int MAX_RECENT_DECISIONS = 256;
    private static final Object DEFAULT_CALLER_KEY = new Object();

    private final String serviceKey;
    private final String methodName;
    private final Object lock = new Object();

    private volatile RetryBudgetRule dynamicRule;
    private final WeakHashMap<Object, RetryBudgetRule> callerUrlRules = new WeakHashMap<>();
    private RetryBudgetRule activeRule;
    private long currentWindowId;
    private long currentWindowFirstAttempts;
    private long currentWindowRetriesUsed;
    private long currentWindowRetriesSuppressed;

    private long totalFirstAttempts;
    private long totalRetriesAllowed;
    private long totalRetriesSuppressed;
    private long totalBizExceptions;
    private long totalTimedOutUnknownOutcome;

    private final Deque<RetryBudgetDecision> recentDecisions = new ArrayDeque<>(MAX_RECENT_DECISIONS);

    public MethodRetryBudget(String serviceKey, String methodName, RetryBudgetRule initialRule) {
        this.serviceKey = serviceKey;
        this.methodName = methodName;
        this.activeRule = initialRule == null ? RetryBudgetRule.disabled() : initialRule;
    }

    /**
     * Atomically publish an online dynamic rule override and update active window state under the per-method lock.
     */
    public void setDynamicRule(RetryBudgetRule newRule) {
        RetryBudgetRule resolved = newRule == null ? RetryBudgetRule.disabled() : newRule;
        synchronized (lock) {
            this.dynamicRule = resolved;
            applyRuleLocked(resolveEffectiveRuleLocked());
        }
    }

    /**
     * Atomically remove an online dynamic rule override and fall back to the combined caller URL rules.
     */
    public void removeDynamicRule() {
        synchronized (lock) {
            if (this.dynamicRule == null) {
                return;
            }
            this.dynamicRule = null;
            applyRuleLocked(resolveEffectiveRuleLocked());
        }
    }

    public RetryBudgetRule getDynamicRule() {
        return dynamicRule;
    }

    /**
     * Apply an online rule update immediately. Resets current window occupancy cleanly
     * only when the effective rule actually changes.
     */
    public void updateRule(RetryBudgetRule newRule) {
        RetryBudgetRule resolved = newRule == null ? RetryBudgetRule.disabled() : newRule;
        synchronized (lock) {
            applyRuleLocked(resolved);
        }
    }

    /**
     * Record a first attempt (attempt 0). First attempts are never blocked by retry budget.
     * Rule resolution happens atomically inside the lock.
     */
    public RetryBudgetDecision recordFirstAttempt(Supplier<RetryBudgetRule> urlRuleSupplier, String requestId) {
        return recordFirstAttempt(DEFAULT_CALLER_KEY, urlRuleSupplier, requestId);
    }

    /**
     * Record a first attempt (attempt 0) for a specific caller reference identity.
     */
    public RetryBudgetDecision recordFirstAttempt(
            Object callerKey, Supplier<RetryBudgetRule> urlRuleSupplier, String requestId) {
        Object key = callerKey != null ? callerKey : DEFAULT_CALLER_KEY;
        long now = System.currentTimeMillis();
        synchronized (lock) {
            if (urlRuleSupplier != null) {
                callerUrlRules.put(key, resolveRuleLocked(urlRuleSupplier));
            }
            applyRuleLocked(resolveEffectiveRuleLocked());
            totalFirstAttempts++;
            if (!activeRule.isEnabled()) {
                return new RetryBudgetDecision(
                        serviceKey,
                        methodName,
                        requestId,
                        0,
                        RetryBudgetDecision.Outcome.FIRST_ATTEMPT,
                        currentWindowId,
                        0L,
                        0L,
                        0,
                        0,
                        -1,
                        false,
                        "First attempt recorded (retry budget disabled/unconfigured) for method " + methodName,
                        now);
            }
            if (currentWindowFirstAttempts >= activeRule.getWindowSize()) {
                currentWindowId++;
                currentWindowFirstAttempts = 0L;
                currentWindowRetriesUsed = 0L;
                currentWindowRetriesSuppressed = 0L;
            }
            currentWindowFirstAttempts++;
            return new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    0,
                    RetryBudgetDecision.Outcome.FIRST_ATTEMPT,
                    currentWindowId,
                    currentWindowFirstAttempts,
                    currentWindowRetriesUsed,
                    activeRule.getWindowSize(),
                    activeRule.getMaxRetries(),
                    -1,
                    false,
                    "First attempt recorded for method " + methodName
                            + " in window " + currentWindowId
                            + " (firstAttempts=" + currentWindowFirstAttempts + "/" + activeRule.getWindowSize() + ")",
                    now);
        }
    }

    /**
     * Evaluate and atomically consume a retry slot from the window current at retry time.
     * Rule resolution happens atomically inside the lock.
     */
    public RetryBudgetDecision tryAcquireRetry(
            Supplier<RetryBudgetRule> urlRuleSupplier, String requestId, int attemptIndex, RpcException lastException) {
        return tryAcquireRetry(DEFAULT_CALLER_KEY, urlRuleSupplier, requestId, attemptIndex, lastException);
    }

    /**
     * Evaluate and atomically consume a retry slot for a specific caller reference identity.
     */
    public RetryBudgetDecision tryAcquireRetry(
            Object callerKey,
            Supplier<RetryBudgetRule> urlRuleSupplier,
            String requestId,
            int attemptIndex,
            RpcException lastException) {
        Object key = callerKey != null ? callerKey : DEFAULT_CALLER_KEY;
        int exCode = lastException != null ? lastException.getCode() : -1;
        boolean timedOut = lastException != null && lastException.isTimeout();
        long now = System.currentTimeMillis();

        synchronized (lock) {
            if (urlRuleSupplier != null) {
                callerUrlRules.put(key, resolveRuleLocked(urlRuleSupplier));
            }
            applyRuleLocked(resolveEffectiveRuleLocked());
            if (!activeRule.isEnabled()) {
                totalRetriesAllowed++;
                RetryBudgetDecision decision = new RetryBudgetDecision(
                        serviceKey,
                        methodName,
                        requestId,
                        attemptIndex,
                        RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED,
                        currentWindowId,
                        0L,
                        0L,
                        0,
                        0,
                        exCode,
                        timedOut,
                        "Retry budget disabled/unconfigured for method " + methodName,
                        now);
                recordDecisionLocked(decision);
                return decision;
            }

            int windowSize = activeRule.getWindowSize();
            int maxRetries = activeRule.getMaxRetries();
            if (currentWindowRetriesUsed < maxRetries) {
                currentWindowRetriesUsed++;
                totalRetriesAllowed++;
                String reason = "Retry allowed for method " + methodName
                        + " in window " + currentWindowId
                        + " (used=" + currentWindowRetriesUsed + "/" + maxRetries
                        + ", firstAttempts=" + currentWindowFirstAttempts + "/" + windowSize + ")";
                RetryBudgetDecision decision = new RetryBudgetDecision(
                        serviceKey,
                        methodName,
                        requestId,
                        attemptIndex,
                        RetryBudgetDecision.Outcome.ALLOWED,
                        currentWindowId,
                        currentWindowFirstAttempts,
                        currentWindowRetriesUsed,
                        windowSize,
                        maxRetries,
                        exCode,
                        timedOut,
                        reason,
                        now);
                recordDecisionLocked(decision);
                return decision;
            }

            currentWindowRetriesSuppressed++;
            totalRetriesSuppressed++;
            String reason = "Retry suppressed for method " + methodName
                    + " in window " + currentWindowId
                    + ": shared budget exhausted (used=" + currentWindowRetriesUsed + "/" + maxRetries
                    + ", firstAttempts=" + currentWindowFirstAttempts + "/" + windowSize + ")";
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED,
                    currentWindowId,
                    currentWindowFirstAttempts,
                    currentWindowRetriesUsed,
                    windowSize,
                    maxRetries,
                    exCode,
                    timedOut,
                    reason,
                    now);
            recordDecisionLocked(decision);
            return decision;
        }
    }

    /**
     * Record a business exception without retrying or consuming retry budget.
     */
    public RetryBudgetDecision recordBizException(String requestId, int attemptIndex, RpcException bizException) {
        int exCode = bizException != null ? bizException.getCode() : RpcException.BIZ_EXCEPTION;
        long now = System.currentTimeMillis();
        synchronized (lock) {
            totalBizExceptions++;
            String reason = "Business exception skipped retry without consuming budget for method " + methodName;
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.SKIPPED_BIZ_EXCEPTION,
                    currentWindowId,
                    currentWindowFirstAttempts,
                    currentWindowRetriesUsed,
                    activeRule.getWindowSize(),
                    activeRule.getMaxRetries(),
                    exCode,
                    false,
                    reason,
                    now);
            recordDecisionLocked(decision);
            return decision;
        }
    }

    /**
     * Separately account for an attempt that timed out after being sent (outcome unknown on provider).
     */
    public RetryBudgetDecision recordTimeoutUnknownOutcome(
            String requestId, int attemptIndex, RpcException timeoutException) {
        int exCode = timeoutException != null ? timeoutException.getCode() : RpcException.TIMEOUT_EXCEPTION;
        long now = System.currentTimeMillis();
        synchronized (lock) {
            totalTimedOutUnknownOutcome++;
            String reason = "Attempt " + attemptIndex + " timed out after dispatch (outcome unknown on provider)"
                    + " for method " + methodName + " in window " + currentWindowId;
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME,
                    currentWindowId,
                    currentWindowFirstAttempts,
                    currentWindowRetriesUsed,
                    activeRule.getWindowSize(),
                    activeRule.getMaxRetries(),
                    exCode,
                    true,
                    reason,
                    now);
            recordDecisionLocked(decision);
            return decision;
        }
    }

    public MethodRetryBudgetSnapshot snapshot() {
        synchronized (lock) {
            return new MethodRetryBudgetSnapshot(
                    serviceKey,
                    methodName,
                    activeRule,
                    currentWindowId,
                    currentWindowFirstAttempts,
                    currentWindowRetriesUsed,
                    currentWindowRetriesSuppressed,
                    totalFirstAttempts,
                    totalRetriesAllowed,
                    totalRetriesSuppressed,
                    totalBizExceptions,
                    totalTimedOutUnknownOutcome,
                    new ArrayList<>(recentDecisions));
        }
    }

    private RetryBudgetRule resolveRuleLocked(Supplier<RetryBudgetRule> ruleSupplier) {
        RetryBudgetRule resolved = ruleSupplier != null ? ruleSupplier.get() : null;
        return resolved == null ? RetryBudgetRule.disabled() : resolved;
    }

    private RetryBudgetRule resolveEffectiveRuleLocked() {
        if (dynamicRule != null) {
            return dynamicRule;
        }
        RetryBudgetRule strictest = null;
        for (RetryBudgetRule candidate : callerUrlRules.values()) {
            if (candidate == null || !candidate.isEnabled()) {
                continue;
            }
            if (strictest == null || isStricter(candidate, strictest)) {
                strictest = candidate;
            }
        }
        return strictest != null ? strictest : RetryBudgetRule.disabled();
    }

    private static boolean isStricter(RetryBudgetRule a, RetryBudgetRule b) {
        long lhs = (long) a.getMaxRetries() * b.getWindowSize();
        long rhs = (long) b.getMaxRetries() * a.getWindowSize();
        if (lhs != rhs) {
            return lhs < rhs;
        }
        if (a.getMaxRetries() != b.getMaxRetries()) {
            return a.getMaxRetries() < b.getMaxRetries();
        }
        return a.getWindowSize() < b.getWindowSize();
    }

    private void applyRuleLocked(RetryBudgetRule newRule) {
        if (newRule.equals(this.activeRule)) {
            return;
        }
        this.activeRule = newRule;
        if (currentWindowFirstAttempts > 0 || currentWindowRetriesUsed > 0 || currentWindowRetriesSuppressed > 0) {
            currentWindowId++;
            currentWindowFirstAttempts = 0L;
            currentWindowRetriesUsed = 0L;
            currentWindowRetriesSuppressed = 0L;
        }
    }

    private void recordDecisionLocked(RetryBudgetDecision decision) {
        if (recentDecisions.size() >= MAX_RECENT_DECISIONS) {
            recentDecisions.pollFirst();
        }
        recentDecisions.addLast(decision);
    }
}
