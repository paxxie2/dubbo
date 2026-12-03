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

/**
 * Thread-safe, per-method shared retry budget tracker within a single consumer process.
 * Enforces discrete complete windows of {@code windowSize} first attempts with at most
 * {@code maxRetries} retries and strictly zero carryover across windows.
 */
public final class MethodRetryBudget {

    private static final int MAX_RECENT_DECISIONS = 256;

    private final String serviceKey;
    private final String methodName;
    private final Object lock = new Object();

    private RetryBudgetRule activeRule;
    private long currentWindowId;
    private long currentWindowFirstAttempts;
    private long currentWindowRetriesUsed;
    private long currentWindowRetriesSuppressed;

    private long prevWindowId = -1L;
    private long prevWindowFirstAttempts;
    private long prevWindowRetriesUsed;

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
     * Apply an online rule update immediately. Resets current window occupancy cleanly
     * when the rule parameters change so stale consumption never leaks into the new rule.
     */
    public void updateRule(RetryBudgetRule newRule) {
        RetryBudgetRule resolved = newRule == null ? RetryBudgetRule.disabled() : newRule;
        synchronized (lock) {
            applyRuleLocked(resolved);
        }
    }

    /**
     * Record a first attempt (attempt 0). First attempts are never blocked by retry budget.
     *
     * @return the window ID assigned to this invocation, or -1 if the budget is disabled.
     */
    public long recordFirstAttempt(RetryBudgetRule effectiveRule) {
        synchronized (lock) {
            applyRuleLocked(effectiveRule == null ? RetryBudgetRule.disabled() : effectiveRule);
            if (!activeRule.isEnabled()) {
                return -1L;
            }
            if (currentWindowFirstAttempts >= activeRule.getWindowSize()) {
                prevWindowId = currentWindowId;
                prevWindowFirstAttempts = currentWindowFirstAttempts;
                prevWindowRetriesUsed = currentWindowRetriesUsed;
                currentWindowId++;
                currentWindowFirstAttempts = 0L;
                currentWindowRetriesUsed = 0L;
                currentWindowRetriesSuppressed = 0L;
            }
            currentWindowFirstAttempts++;
            totalFirstAttempts++;
            return currentWindowId;
        }
    }

    /**
     * Evaluate and atomically consume a retry slot for the given invocation's window.
     */
    public RetryBudgetDecision tryAcquireRetry(
            RetryBudgetRule effectiveRule,
            long assignedWindowId,
            String requestId,
            int attemptIndex,
            RpcException lastException) {
        int exCode = lastException != null ? lastException.getCode() : -1;
        boolean timedOut = lastException != null && lastException.isTimeout();
        long now = System.currentTimeMillis();

        synchronized (lock) {
            applyRuleLocked(effectiveRule == null ? RetryBudgetRule.disabled() : effectiveRule);
            if (!activeRule.isEnabled()) {
                RetryBudgetDecision decision = new RetryBudgetDecision(
                        serviceKey,
                        methodName,
                        requestId,
                        attemptIndex,
                        RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED,
                        currentWindowId,
                        currentWindowFirstAttempts,
                        currentWindowRetriesUsed,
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
            long targetWindowId = assignedWindowId < 0 ? currentWindowId : assignedWindowId;

            if (targetWindowId == currentWindowId) {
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

            if (targetWindowId == prevWindowId) {
                if (prevWindowRetriesUsed < maxRetries) {
                    prevWindowRetriesUsed++;
                    totalRetriesAllowed++;
                    String reason = "Retry allowed for method " + methodName
                            + " in previous window " + prevWindowId
                            + " (used=" + prevWindowRetriesUsed + "/" + maxRetries
                            + ", firstAttempts=" + prevWindowFirstAttempts + "/" + windowSize + ")";
                    RetryBudgetDecision decision = new RetryBudgetDecision(
                            serviceKey,
                            methodName,
                            requestId,
                            attemptIndex,
                            RetryBudgetDecision.Outcome.ALLOWED,
                            prevWindowId,
                            prevWindowFirstAttempts,
                            prevWindowRetriesUsed,
                            windowSize,
                            maxRetries,
                            exCode,
                            timedOut,
                            reason,
                            now);
                    recordDecisionLocked(decision);
                    return decision;
                }
                totalRetriesSuppressed++;
                String reason = "Retry suppressed for method " + methodName
                        + " in previous window " + prevWindowId
                        + ": shared budget exhausted (used=" + prevWindowRetriesUsed + "/" + maxRetries
                        + ", firstAttempts=" + prevWindowFirstAttempts + "/" + windowSize + ")";
                RetryBudgetDecision decision = new RetryBudgetDecision(
                        serviceKey,
                        methodName,
                        requestId,
                        attemptIndex,
                        RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED,
                        prevWindowId,
                        prevWindowFirstAttempts,
                        prevWindowRetriesUsed,
                        windowSize,
                        maxRetries,
                        exCode,
                        timedOut,
                        reason,
                        now);
                recordDecisionLocked(decision);
                return decision;
            }

            totalRetriesSuppressed++;
            String reason = "Retry suppressed for method " + methodName
                    + ": origin window " + targetWindowId
                    + " expired (currentWindow=" + currentWindowId + ", no carryover)";
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.SUPPRESSED_BUDGET_EXHAUSTED,
                    targetWindowId,
                    0L,
                    maxRetries,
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
    public RetryBudgetDecision recordBizException(
            long assignedWindowId, String requestId, int attemptIndex, RpcException bizException) {
        int exCode = bizException != null ? bizException.getCode() : RpcException.BIZ_EXCEPTION;
        long now = System.currentTimeMillis();
        synchronized (lock) {
            totalBizExceptions++;
            long windowId = assignedWindowId >= 0 ? assignedWindowId : currentWindowId;
            String reason = "Business exception skipped retry without consuming budget for method " + methodName;
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.SKIPPED_BIZ_EXCEPTION,
                    windowId,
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
    public void recordTimeoutUnknownOutcome() {
        synchronized (lock) {
            totalTimedOutUnknownOutcome++;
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
        prevWindowId = -1L;
        prevWindowFirstAttempts = 0L;
        prevWindowRetriesUsed = 0L;
    }

    private void recordDecisionLocked(RetryBudgetDecision decision) {
        if (recentDecisions.size() >= MAX_RECENT_DECISIONS) {
            recentDecisions.pollFirst();
        }
        recentDecisions.addLast(decision);
    }
}
