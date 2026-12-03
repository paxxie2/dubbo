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

/**
 * Explainable decision record for a single retry evaluation or business-exception skip.
 */
public final class RetryBudgetDecision {

    public enum Outcome {
        FIRST_ATTEMPT,
        ALLOWED,
        SUPPRESSED_BUDGET_EXHAUSTED,
        BYPASSED_UNCONFIGURED,
        SKIPPED_BIZ_EXCEPTION,
        TIMEOUT_UNKNOWN_OUTCOME
    }

    private final String serviceKey;
    private final String methodName;
    private final String requestId;
    private final int attemptIndex;
    private final Outcome outcome;
    private final long windowId;
    private final long windowFirstAttempts;
    private final long windowRetriesUsed;
    private final int windowSize;
    private final int maxRetries;
    private final int lastExceptionCode;
    private final boolean timedOutUnknownOutcome;
    private final String reason;
    private final long timestampMs;

    public RetryBudgetDecision(
            String serviceKey,
            String methodName,
            String requestId,
            int attemptIndex,
            Outcome outcome,
            long windowId,
            long windowFirstAttempts,
            long windowRetriesUsed,
            int windowSize,
            int maxRetries,
            int lastExceptionCode,
            boolean timedOutUnknownOutcome,
            String reason,
            long timestampMs) {
        this.serviceKey = serviceKey;
        this.methodName = methodName;
        this.requestId = requestId;
        this.attemptIndex = attemptIndex;
        this.outcome = outcome;
        this.windowId = windowId;
        this.windowFirstAttempts = windowFirstAttempts;
        this.windowRetriesUsed = windowRetriesUsed;
        this.windowSize = windowSize;
        this.maxRetries = maxRetries;
        this.lastExceptionCode = lastExceptionCode;
        this.timedOutUnknownOutcome = timedOutUnknownOutcome;
        this.reason = reason;
        this.timestampMs = timestampMs;
    }

    public boolean isAllowed() {
        return outcome == Outcome.ALLOWED || outcome == Outcome.BYPASSED_UNCONFIGURED;
    }

    public String getServiceKey() {
        return serviceKey;
    }

    public String getMethodName() {
        return methodName;
    }

    public String getRequestId() {
        return requestId;
    }

    public int getAttemptIndex() {
        return attemptIndex;
    }

    public Outcome getOutcome() {
        return outcome;
    }

    public long getWindowId() {
        return windowId;
    }

    public long getWindowFirstAttempts() {
        return windowFirstAttempts;
    }

    public long getWindowRetriesUsed() {
        return windowRetriesUsed;
    }

    public int getWindowSize() {
        return windowSize;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public int getLastExceptionCode() {
        return lastExceptionCode;
    }

    public boolean isTimedOutUnknownOutcome() {
        return timedOutUnknownOutcome;
    }

    public String getReason() {
        return reason;
    }

    public long getTimestampMs() {
        return timestampMs;
    }

    @Override
    public String toString() {
        return "RetryBudgetDecision{"
                + "serviceKey='" + serviceKey + '\''
                + ", methodName='" + methodName + '\''
                + ", requestId='" + requestId + '\''
                + ", attemptIndex=" + attemptIndex
                + ", outcome=" + outcome
                + ", windowId=" + windowId
                + ", windowFirstAttempts=" + windowFirstAttempts
                + ", windowRetriesUsed=" + windowRetriesUsed
                + ", windowSize=" + windowSize
                + ", maxRetries=" + maxRetries
                + ", lastExceptionCode=" + lastExceptionCode
                + ", timedOutUnknownOutcome=" + timedOutUnknownOutcome
                + ", reason='" + reason + '\''
                + '}';
    }
}
