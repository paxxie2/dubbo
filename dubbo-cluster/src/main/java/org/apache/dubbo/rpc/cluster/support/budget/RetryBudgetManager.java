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

    public long recordFirstAttempt(String serviceKey, String methodName, RetryBudgetRule rule) {
        if (rule == null || !rule.isEnabled()) {
            return -1L;
        }
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, rule);
        return budget.recordFirstAttempt(rule);
    }

    public RetryBudgetDecision tryAcquireRetry(
            URL consumerUrl,
            String serviceKey,
            String methodName,
            long assignedWindowId,
            String requestId,
            int attemptIndex,
            RpcException lastException) {
        RetryBudgetRule currentRule = resolveRule(consumerUrl, serviceKey, methodName);
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, currentRule);
        RetryBudgetDecision decision =
                budget.tryAcquireRetry(currentRule, assignedWindowId, requestId, attemptIndex, lastException);
        notifyListeners(decision);
        return decision;
    }

    public RetryBudgetDecision recordBizException(
            String serviceKey,
            String methodName,
            long assignedWindowId,
            String requestId,
            int attemptIndex,
            RpcException bizException,
            RetryBudgetRule rule) {
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, rule);
        RetryBudgetDecision decision =
                budget.recordBizException(assignedWindowId, requestId, attemptIndex, bizException);
        notifyListeners(decision);
        return decision;
    }

    public void recordTimeoutUnknownOutcome(String serviceKey, String methodName, RetryBudgetRule rule) {
        MethodRetryBudget budget = getOrCreateBudget(serviceKey, methodName, rule);
        budget.recordTimeoutUnknownOutcome();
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
        for (Consumer<RetryBudgetDecision> listener : decisionListeners) {
            listener.accept(decision);
        }
    }
}
