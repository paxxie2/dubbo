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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Immutable per-method diagnostic snapshot of shared retry budget usage, explanations,
 * and separately accounted timed-out unknown-outcome requests.
 */
public final class MethodRetryBudgetSnapshot {

    private final String serviceKey;
    private final String methodName;
    private final RetryBudgetRule activeRule;
    private final long currentWindowId;
    private final long currentWindowFirstAttempts;
    private final long currentWindowRetriesUsed;
    private final long currentWindowRetriesSuppressed;
    private final long totalFirstAttempts;
    private final long totalRetriesAllowed;
    private final long totalRetriesSuppressed;
    private final long totalBizExceptions;
    private final long totalTimedOutUnknownOutcome;
    private final List<RetryBudgetDecision> recentDecisions;

    public MethodRetryBudgetSnapshot(
            String serviceKey,
            String methodName,
            RetryBudgetRule activeRule,
            long currentWindowId,
            long currentWindowFirstAttempts,
            long currentWindowRetriesUsed,
            long currentWindowRetriesSuppressed,
            long totalFirstAttempts,
            long totalRetriesAllowed,
            long totalRetriesSuppressed,
            long totalBizExceptions,
            long totalTimedOutUnknownOutcome,
            List<RetryBudgetDecision> recentDecisions) {
        this.serviceKey = serviceKey;
        this.methodName = methodName;
        this.activeRule = activeRule;
        this.currentWindowId = currentWindowId;
        this.currentWindowFirstAttempts = currentWindowFirstAttempts;
        this.currentWindowRetriesUsed = currentWindowRetriesUsed;
        this.currentWindowRetriesSuppressed = currentWindowRetriesSuppressed;
        this.totalFirstAttempts = totalFirstAttempts;
        this.totalRetriesAllowed = totalRetriesAllowed;
        this.totalRetriesSuppressed = totalRetriesSuppressed;
        this.totalBizExceptions = totalBizExceptions;
        this.totalTimedOutUnknownOutcome = totalTimedOutUnknownOutcome;
        this.recentDecisions = recentDecisions == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(new ArrayList<>(recentDecisions));
    }

    public String getServiceKey() {
        return serviceKey;
    }

    public String getMethodName() {
        return methodName;
    }

    public RetryBudgetRule getActiveRule() {
        return activeRule;
    }

    public long getCurrentWindowId() {
        return currentWindowId;
    }

    public long getCurrentWindowFirstAttempts() {
        return currentWindowFirstAttempts;
    }

    public long getCurrentWindowRetriesUsed() {
        return currentWindowRetriesUsed;
    }

    public long getCurrentWindowRetriesSuppressed() {
        return currentWindowRetriesSuppressed;
    }

    public long getTotalFirstAttempts() {
        return totalFirstAttempts;
    }

    public long getTotalRetriesAllowed() {
        return totalRetriesAllowed;
    }

    public long getTotalRetriesSuppressed() {
        return totalRetriesSuppressed;
    }

    public long getTotalBizExceptions() {
        return totalBizExceptions;
    }

    public long getTotalTimedOutUnknownOutcome() {
        return totalTimedOutUnknownOutcome;
    }

    public List<RetryBudgetDecision> getRecentDecisions() {
        return recentDecisions;
    }
}
