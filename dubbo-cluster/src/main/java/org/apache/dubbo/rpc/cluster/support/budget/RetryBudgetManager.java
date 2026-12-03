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
import java.util.function.Supplier;

/**
 * Single-consumer-process manager for per-method shared retry budgets.
 * Registered on {@link ApplicationModel} via {@code ClusterScopeModelInitializer}.
 */
public class RetryBudgetManager {

    private static final Logger logger = LoggerFactory.getLogger(RetryBudgetManager.class);

    private final ConcurrentHashMap<String, MethodRetryBudget> budgets = new ConcurrentHashMap<>();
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
     * Online rule override for a specific service method. Rule publication and window update
     * execute atomically under the per-method lock.
     */
    public void setRule(String serviceKey, String methodName, RetryBudgetRule rule) {
        String key = buildKey(serviceKey, methodName);
        RetryBudgetRule resolved = rule == null ? RetryBudgetRule.disabled() : rule;
        MethodRetryBudget budget = getOrCreateBudget(key, serviceKey, methodName);
        budget.setDynamicRule(resolved);
    }

    /**
     * Remove an online rule override, falling back to the effective consumer URL method parameters.
     * If no override was present, or if the fallback URL rule equals the currently active rule,
     * existing window occupancy is preserved without replenishing quota.
     */
    public void removeRule(String serviceKey, String methodName) {
        MethodRetryBudget budget = budgets.get(buildKey(serviceKey, methodName));
        if (budget != null) {
            budget.removeDynamicRule();
        }
    }

    /**
     * Resolve the currently effective retry budget rule for a method.
     * Precedence: online dynamic override > effective consumer URL method parameters > disabled.
     */
    public RetryBudgetRule resolveRule(URL consumerUrl, String serviceKey, String methodName) {
        MethodRetryBudget budget = budgets.get(buildKey(serviceKey, methodName));
        if (budget != null) {
            RetryBudgetRule override = budget.getDynamicRule();
            if (override != null) {
                return override;
            }
        }
        return RetryBudgetRule.fromUrl(consumerUrl, methodName);
    }

    /**
     * Record a first attempt (attempt 0) for every invoked method (configured or unconfigured),
     * resolving the effective rule atomically inside the per-method lock.
     */
    public void recordFirstAttempt(
            Supplier<URL> consumerUrlSupplier, String serviceKey, String methodName, String requestId) {
        recordFirstAttempt(null, consumerUrlSupplier, serviceKey, methodName, requestId);
    }

    public void recordFirstAttempt(
            Object callerKey,
            Supplier<URL> consumerUrlSupplier,
            String serviceKey,
            String methodName,
            String requestId) {
        String key = buildKey(serviceKey, methodName);
        MethodRetryBudget budget = getOrCreateBudget(key, serviceKey, methodName);
        RetryBudgetDecision decision =
                budget.recordFirstAttempt(callerKey, () -> resolveUrlRule(consumerUrlSupplier, methodName), requestId);
        notifyListeners(decision);
    }

    /**
     * Evaluate a retry attempt against the latest effective consumer URL rule atomically inside the lock.
     */
    public RetryBudgetDecision tryAcquireRetry(
            Supplier<URL> consumerUrlSupplier,
            String serviceKey,
            String methodName,
            String requestId,
            int attemptIndex,
            RpcException lastException) {
        return tryAcquireRetry(
                null, consumerUrlSupplier, serviceKey, methodName, requestId, attemptIndex, lastException);
    }

    public RetryBudgetDecision tryAcquireRetry(
            Object callerKey,
            Supplier<URL> consumerUrlSupplier,
            String serviceKey,
            String methodName,
            String requestId,
            int attemptIndex,
            RpcException lastException) {
        String key = buildKey(serviceKey, methodName);
        MethodRetryBudget budget = getOrCreateBudget(key, serviceKey, methodName);
        RetryBudgetDecision decision = budget.tryAcquireRetry(
                callerKey,
                () -> resolveUrlRule(consumerUrlSupplier, methodName),
                requestId,
                attemptIndex,
                lastException);
        notifyListeners(decision);
        return decision;
    }

    public RetryBudgetDecision recordBizException(
            String serviceKey, String methodName, String requestId, int attemptIndex, RpcException bizException) {
        String key = buildKey(serviceKey, methodName);
        MethodRetryBudget budget = getOrCreateBudget(key, serviceKey, methodName);
        RetryBudgetDecision decision = budget.recordBizException(requestId, attemptIndex, bizException);
        notifyListeners(decision);
        return decision;
    }

    public void recordTimeoutUnknownOutcome(
            String serviceKey, String methodName, String requestId, int attemptIndex, RpcException timeoutException) {
        String key = buildKey(serviceKey, methodName);
        MethodRetryBudget budget = getOrCreateBudget(key, serviceKey, methodName);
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
        decisionListeners.clear();
    }

    private RetryBudgetRule resolveUrlRule(Supplier<URL> consumerUrlSupplier, String methodName) {
        URL url = consumerUrlSupplier != null ? consumerUrlSupplier.get() : null;
        return RetryBudgetRule.fromUrl(url, methodName);
    }

    private MethodRetryBudget getOrCreateBudget(String key, String serviceKey, String methodName) {
        return budgets.computeIfAbsent(
                key, k -> new MethodRetryBudget(serviceKey, methodName, RetryBudgetRule.disabled()));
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
