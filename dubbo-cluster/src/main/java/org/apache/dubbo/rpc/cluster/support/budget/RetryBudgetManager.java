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
import org.apache.dubbo.common.logger.Logger;
import org.apache.dubbo.common.logger.LoggerFactory;
import org.apache.dubbo.common.utils.StringUtils;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.model.ApplicationModel;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * Single-consumer-process manager for per-method shared retry budgets.
 * Registered on {@link ApplicationModel} via {@code ClusterScopeModelInitializer}.
 */
public class RetryBudgetManager {

    private static final Logger logger = LoggerFactory.getLogger(RetryBudgetManager.class);

    private final ConcurrentHashMap<String, MethodRetryBudget> budgets = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, RetryBudgetRule> dynamicRules = new ConcurrentHashMap<>();
    private final List<Consumer<RetryBudgetDecision>> decisionListeners = new CopyOnWriteArrayList<>();

    public static RetryBudgetManager get(ApplicationModel applicationModel) {
        ApplicationModel model = applicationModel != null ? applicationModel : ApplicationModel.defaultModel();
        return model.getBeanFactory().getOrRegisterBean(RetryBudgetManager.class);
    }

    public static RetryBudgetManager fromUrl(URL url) {
        ApplicationModel model = url != null ? url.getOrDefaultApplicationModel() : ApplicationModel.defaultModel();
        return get(model);
    }

    public static String buildKey(String serviceKey, String methodName) {
        String svc = StringUtils.isEmpty(serviceKey) ? "" : serviceKey;
        String method = StringUtils.isEmpty(methodName) ? "" : methodName;
        return svc + "#" + method;
    }

    public boolean hasDecisionListeners() {
        return !decisionListeners.isEmpty();
    }

    /**
     * Online rule override for a specific service method. Takes effect immediately on subsequent calls.
     */
    public void setRule(String serviceKey, String methodName, RetryBudgetRule rule) {
        String key = buildKey(serviceKey, methodName);
        RetryBudgetRule resolved = rule == null ? RetryBudgetRule.disabled() : rule;
        dynamicRules.put(key, resolved);
        MethodRetryBudget budget = budgets.get(key);
        if (budget != null) {
            budget.updateRule(resolved);
        }
    }

    /**
     * Remove an online rule override, falling back to the effective consumer URL method parameters.
     */
    public void removeRule(String serviceKey, String methodName) {
        String key = buildKey(serviceKey, methodName);
        dynamicRules.remove(key);
        MethodRetryBudget budget = budgets.get(key);
        if (budget != null) {
            budget.updateRule(RetryBudgetRule.disabled());
        }
    }

    /**
     * Resolve the currently effective retry budget rule for a method.
     * Precedence: online dynamic override > effective consumer URL method parameters > disabled.
     */
    public RetryBudgetRule resolveRule(URL consumerUrl, String serviceKey, String methodName) {
        RetryBudgetRule override = dynamicRules.get(buildKey(serviceKey, methodName));
        if (override != null) {
            return override;
        }
        return RetryBudgetRule.fromUrl(consumerUrl, methodName);
    }

    /**
     * Record a first attempt (attempt 0).
     * When the rule is disabled, still syncs any existing tracked budget so URL-based disable/re-enable
     * starts with fresh quota, and emits a FIRST_ATTEMPT diagnostic event if listeners are attached.
     */
    public void recordFirstAttempt(String serviceKey, String methodName, RetryBudgetRule rule, String requestId) {
        String key = buildKey(serviceKey, methodName);
        if (rule == null || !rule.isEnabled()) {
            MethodRetryBudget existing = budgets.get(key);
            if (existing != null) {
                existing.updateRule(RetryBudgetRule.disabled());
            }
            if (!decisionListeners.isEmpty()) {
                RetryBudgetDecision decision = new RetryBudgetDecision(
                        serviceKey,
                        methodName,
                        requestId,
                        0,
                        RetryBudgetDecision.Outcome.FIRST_ATTEMPT,
                        0L,
                        0L,
                        0L,
                        0,
                        0,
                        -1,
                        false,
                        "First attempt recorded (retry budget disabled/unconfigured) for method " + methodName,
                        System.currentTimeMillis());
                notifyListeners(decision);
            }
            return;
        }
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, rule);
        RetryBudgetDecision decision = budget.recordFirstAttempt(rule, requestId);
        notifyListeners(decision);
    }

    /**
     * Evaluate a retry attempt against the latest effective consumer URL rule.
     */
    public RetryBudgetDecision tryAcquireRetry(
            URL latestConsumerUrl,
            String serviceKey,
            String methodName,
            String requestId,
            int attemptIndex,
            RpcException lastException) {
        RetryBudgetRule currentRule = resolveRule(latestConsumerUrl, serviceKey, methodName);
        String key = buildKey(serviceKey, methodName);
        if (!currentRule.isEnabled()) {
            MethodRetryBudget existing = budgets.get(key);
            if (existing != null) {
                RetryBudgetDecision decision =
                        existing.tryAcquireRetry(currentRule, requestId, attemptIndex, lastException);
                notifyListeners(decision);
                return decision;
            }
            int exCode = lastException != null ? lastException.getCode() : -1;
            boolean timedOut = lastException != null && lastException.isTimeout();
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.BYPASSED_UNCONFIGURED,
                    0L,
                    0L,
                    0L,
                    0,
                    0,
                    exCode,
                    timedOut,
                    "Retry budget disabled/unconfigured for method " + methodName,
                    System.currentTimeMillis());
            notifyListeners(decision);
            return decision;
        }
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, currentRule);
        RetryBudgetDecision decision = budget.tryAcquireRetry(currentRule, requestId, attemptIndex, lastException);
        notifyListeners(decision);
        return decision;
    }

    public RetryBudgetDecision recordBizException(
            String serviceKey,
            String methodName,
            String requestId,
            int attemptIndex,
            RpcException bizException,
            RetryBudgetRule rule) {
        if (rule == null || !rule.isEnabled()) {
            if (decisionListeners.isEmpty()) {
                return null;
            }
            int exCode = bizException != null ? bizException.getCode() : RpcException.BIZ_EXCEPTION;
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.SKIPPED_BIZ_EXCEPTION,
                    0L,
                    0L,
                    0L,
                    0,
                    0,
                    exCode,
                    false,
                    "Business exception skipped retry without consuming budget for method " + methodName,
                    System.currentTimeMillis());
            notifyListeners(decision);
            return decision;
        }
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, rule);
        RetryBudgetDecision decision = budget.recordBizException(requestId, attemptIndex, bizException);
        notifyListeners(decision);
        return decision;
    }

    public void recordTimeoutUnknownOutcome(
            String serviceKey,
            String methodName,
            String requestId,
            int attemptIndex,
            RpcException timeoutException,
            RetryBudgetRule rule) {
        if (rule == null || !rule.isEnabled()) {
            if (decisionListeners.isEmpty()) {
                return;
            }
            int exCode = timeoutException != null ? timeoutException.getCode() : RpcException.TIMEOUT_EXCEPTION;
            RetryBudgetDecision decision = new RetryBudgetDecision(
                    serviceKey,
                    methodName,
                    requestId,
                    attemptIndex,
                    RetryBudgetDecision.Outcome.TIMEOUT_UNKNOWN_OUTCOME,
                    0L,
                    0L,
                    0L,
                    0,
                    0,
                    exCode,
                    true,
                    "Attempt " + attemptIndex + " timed out after dispatch (outcome unknown on provider)"
                            + " for method " + methodName,
                    System.currentTimeMillis());
            notifyListeners(decision);
            return;
        }
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, rule);
        RetryBudgetDecision decision = budget.recordTimeoutUnknownOutcome(requestId, attemptIndex, timeoutException);
        notifyListeners(decision);
    }

    public MethodRetryBudgetSnapshot getSnapshot(String serviceKey, String methodName) {
        MethodRetryBudget budget = budgets.get(buildKey(serviceKey, methodName));
        return budget == null ? null : budget.snapshot();
    }

    public Map<String, MethodRetryBudgetSnapshot> getAllSnapshots() {
        Map<String, MethodRetryBudgetSnapshot> result = new LinkedHashMap<>();
        for (Map.Entry<String, MethodRetryBudget> entry : budgets.entrySet()) {
            result.put(entry.getKey(), entry.getValue().snapshot());
        }
        return Collections.unmodifiableMap(result);
    }

    public void addDecisionListener(Consumer<RetryBudgetDecision> listener) {
        if (listener != null) {
            decisionListeners.add(listener);
        }
    }

    public void removeDecisionListener(Consumer<RetryBudgetDecision> listener) {
        if (listener != null) {
            decisionListeners.remove(listener);
        }
    }

    public void clear() {
        budgets.clear();
        dynamicRules.clear();
        decisionListeners.clear();
    }

    private MethodRetryBudget getOrCreateBudget(String serviceKey, String methodName, RetryBudgetRule rule) {
        String key = buildKey(serviceKey, methodName);
        return budgets.computeIfAbsent(key, k -> new MethodRetryBudget(serviceKey, methodName, rule));
    }

    private void notifyListeners(RetryBudgetDecision decision) {
        if (decision == null || decisionListeners.isEmpty()) {
            return;
        }
        for (Consumer<RetryBudgetDecision> listener : decisionListeners) {
            try {
                listener.accept(decision);
            } catch (Throwable t) {
                logger.warn("Retry budget decision listener threw an exception; ignoring to preserve RPC semantics", t);
            }
        }
    }
}
