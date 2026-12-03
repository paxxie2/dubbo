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
import org.apache.dubbo.common.utils.StringUtils;

import java.util.Objects;

import static org.apache.dubbo.rpc.cluster.Constants.DEFAULT_RETRY_BUDGET_MAX_RETRIES;
import static org.apache.dubbo.rpc.cluster.Constants.DEFAULT_RETRY_BUDGET_WINDOW_SIZE;
import static org.apache.dubbo.rpc.cluster.Constants.RETRY_BUDGET_ENABLED_KEY;
import static org.apache.dubbo.rpc.cluster.Constants.RETRY_BUDGET_MAX_RETRIES_KEY;
import static org.apache.dubbo.rpc.cluster.Constants.RETRY_BUDGET_WINDOW_SIZE_KEY;

/**
 * Immutable per-method retry budget rule.
 * Each complete window of {@code windowSize} first attempts permits at most {@code maxRetries} retries
 * with no carryover across windows.
 */
public final class RetryBudgetRule {

    private static final RetryBudgetRule DISABLED = new RetryBudgetRule(false, 0, 0);

    private final boolean enabled;
    private final int windowSize;
    private final int maxRetries;

    private RetryBudgetRule(boolean enabled, int windowSize, int maxRetries) {
        this.enabled = enabled;
        this.windowSize = windowSize;
        this.maxRetries = maxRetries;
    }

    public static RetryBudgetRule disabled() {
        return DISABLED;
    }

    public static RetryBudgetRule of(int windowSize, int maxRetries) {
        if (windowSize <= 0) {
            throw new IllegalArgumentException("retry budget windowSize must be > 0, got: " + windowSize);
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("retry budget maxRetries must be >= 0, got: " + maxRetries);
        }
        return new RetryBudgetRule(true, windowSize, maxRetries);
    }

    /**
     * Resolve a method-level retry budget rule from the effective consumer URL.
     * Supports online updates when the directory refreshes consumer URL parameters via configurators.
     */
    public static RetryBudgetRule fromUrl(URL url, String methodName) {
        if (url == null) {
            return DISABLED;
        }
        String enabledParam = resolveMethodParam(url, methodName, RETRY_BUDGET_ENABLED_KEY);
        if ("false".equalsIgnoreCase(enabledParam)) {
            return DISABLED;
        }
        String windowParam = resolveMethodParam(url, methodName, RETRY_BUDGET_WINDOW_SIZE_KEY);
        String maxRetriesParam = resolveMethodParam(url, methodName, RETRY_BUDGET_MAX_RETRIES_KEY);
        boolean explicitlyEnabled = "true".equalsIgnoreCase(enabledParam);
        boolean hasBudgetParams = StringUtils.isNotEmpty(windowParam) || StringUtils.isNotEmpty(maxRetriesParam);
        if (!explicitlyEnabled && !hasBudgetParams) {
            return DISABLED;
        }
        int windowSize = parsePositiveInt(windowParam, DEFAULT_RETRY_BUDGET_WINDOW_SIZE);
        int maxRetries = parseNonNegativeInt(maxRetriesParam, DEFAULT_RETRY_BUDGET_MAX_RETRIES);
        return new RetryBudgetRule(true, windowSize, maxRetries);
    }

    private static String resolveMethodParam(URL url, String methodName, String key) {
        if (StringUtils.isNotEmpty(methodName)) {
            String strict = url.getMethodParameterStrict(methodName, key);
            if (StringUtils.isNotEmpty(strict)) {
                return strict;
            }
            String prefixed = url.getParameter(methodName + "." + key);
            if (StringUtils.isNotEmpty(prefixed)) {
                return prefixed;
            }
        }
        return url.getParameter(key);
    }

    private static int parsePositiveInt(String raw, int defaultValue) {
        if (StringUtils.isEmpty(raw)) {
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            return parsed > 0 ? parsed : defaultValue;
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    private static int parseNonNegativeInt(String raw, int defaultValue) {
        if (StringUtils.isEmpty(raw)) {
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            return parsed >= 0 ? parsed : defaultValue;
        } catch (NumberFormatException ignored) {
            return defaultValue;
        }
    }

    public boolean isEnabled() {
        return enabled;
    }

    public int getWindowSize() {
        return windowSize;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RetryBudgetRule)) {
            return false;
        }
        RetryBudgetRule that = (RetryBudgetRule) o;
        return enabled == that.enabled && windowSize == that.windowSize && maxRetries == that.maxRetries;
    }

    @Override
    public int hashCode() {
        return Objects.hash(enabled, windowSize, maxRetries);
    }

    @Override
    public String toString() {
        if (!enabled) {
            return "RetryBudgetRule{disabled}";
        }
        return "RetryBudgetRule{windowSize=" + windowSize + ", maxRetries=" + maxRetries + "}";
    }
}
