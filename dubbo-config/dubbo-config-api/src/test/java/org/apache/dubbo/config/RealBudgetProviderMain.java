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

import org.apache.dubbo.rpc.Filter;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.model.ApplicationModel;
import org.apache.dubbo.rpc.model.FrameworkModel;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Serializable;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Standalone child-JVM Dubbo TCP provider used by {@link FailoverRetryBudgetRealRuntimeTest}
 * to guarantee true multi-process isolation (separate heap, GC, Netty event loops, and fault state).
 */
public final class RealBudgetProviderMain {

    public interface BudgetBenchService {
        String slowMethod(String requestId) throws BizDemoException;

        String healthyMethod(String requestId);
    }

    public static class BizDemoException extends Exception implements Serializable {
        private static final long serialVersionUID = 1L;

        public BizDemoException(String message) {
            super(message);
        }
    }

    private static final AtomicReference<BenchProviderImpl> ACTIVE_IMPL = new AtomicReference<>();

    public static final class ExplicitFailFilter implements Filter {
        @Override
        public Result invoke(Invoker<?> invoker, Invocation invocation) throws RpcException {
            BenchProviderImpl impl = ACTIVE_IMPL.get();
            if (impl != null
                    && "slowMethod".equals(invocation.getMethodName())
                    && "MIXED_FAULT_TIMEOUT".equals(impl.getSlowMode())) {
                Object[] args = invocation.getArguments();
                if (args != null && args.length > 0 && args[0] instanceof String) {
                    String reqId = (String) args[0];
                    if (reqId.contains("-fail-")) {
                        impl.recordSlowReceipt(reqId);
                        throw new RpcException(
                                RpcException.NETWORK_EXCEPTION, "explicit-fail:" + impl.getProviderId() + ":" + reqId);
                    }
                }
            }
            return invoker.invoke(invocation);
        }
    }

    private static final class BenchProviderImpl implements BudgetBenchService {
        private final String providerId;
        private final AtomicReference<String> slowMode = new AtomicReference<>("HEALTHY");
        private final AtomicReference<String> healthyMode = new AtomicReference<>("HEALTHY");
        private final ConcurrentHashMap<String, AtomicInteger> slowReceivedById = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, AtomicInteger> healthyReceivedById = new ConcurrentHashMap<>();
        private final Set<String> slowCompletedAfterSleep = ConcurrentHashMap.newKeySet();

        BenchProviderImpl(String providerId) {
            this.providerId = providerId;
        }

        @Override
        public String slowMethod(String requestId) throws BizDemoException {
            recordSlowReceipt(requestId);
            String mode = slowMode.get();
            if ("BIZ_ERROR".equals(mode)) {
                throw new BizDemoException("biz-error:" + providerId + ":" + requestId);
            }
            if ("BIZ_RPC_ERROR".equals(mode)) {
                throw new RpcException(
                        RpcException.BIZ_EXCEPTION,
                        "biz-rpc:" + providerId + ":" + requestId,
                        new IllegalStateException("biz-cause:" + requestId));
            }
            if ("FAULT_SLOW".equals(mode)) {
                sleepSilently(140L);
                slowCompletedAfterSleep.add(requestId);
                return providerId + ":slow-late:" + requestId;
            }
            if ("MIXED_FAULT_TIMEOUT".equals(mode)) {
                if (requestId != null && requestId.contains("-slow-")) {
                    sleepSilently(140L);
                    slowCompletedAfterSleep.add(requestId);
                    return providerId + ":mixed-late:" + requestId;
                }
                return providerId + ":mixed-ok:" + requestId;
            }
            if (mode.startsWith("FAIL_ID:")
                    && mode.substring("FAIL_ID:".length()).equals(requestId)) {
                sleepSilently(140L);
                slowCompletedAfterSleep.add(requestId);
                return providerId + ":fail-id-late:" + requestId;
            }
            return providerId + ":ok:" + requestId;
        }

        @Override
        public String healthyMethod(String requestId) {
            healthyReceivedById
                    .computeIfAbsent(requestId, k -> new AtomicInteger())
                    .incrementAndGet();
            if ("FAULT_SLOW".equals(healthyMode.get())) {
                sleepSilently(140L);
                return providerId + ":healthy-late:" + requestId;
            }
            return providerId + ":healthy:" + requestId;
        }

        void recordSlowReceipt(String requestId) {
            slowReceivedById
                    .computeIfAbsent(requestId, k -> new AtomicInteger())
                    .incrementAndGet();
        }

        String getProviderId() {
            return providerId;
        }

        String getSlowMode() {
            return slowMode.get();
        }

        void setSlowMode(String mode) {
            slowMode.set(mode);
        }

        void setHealthyMode(String mode) {
            healthyMode.set(mode);
        }

        void reset() {
            slowReceivedById.clear();
            healthyReceivedById.clear();
            slowCompletedAfterSleep.clear();
        }

        private static void sleepSilently(long millis) {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) {
            throw new IllegalArgumentException("Usage: RealBudgetProviderMain <providerId> <dubboPort> <controlPort>");
        }
        String providerId = args[0];
        int dubboPort = Integer.parseInt(args[1]);
        int controlPort = Integer.parseInt(args[2]);

        FrameworkModel frameworkModel = new FrameworkModel();
        ApplicationModel appModel = frameworkModel.newApplication();
        ApplicationConfig appConfig = new ApplicationConfig("budget-" + providerId);
        appConfig.setQosEnable(false);
        appModel.getApplicationConfigManager().setApplication(appConfig);

        ProtocolConfig protocol = new ProtocolConfig("dubbo", dubboPort);
        protocol.setThreads(300);
        protocol.setSerialization("hessian2");
        protocol.setPreferSerialization("hessian2");
        RegistryConfig registry = new RegistryConfig(RegistryConfig.NO_AVAILABLE);

        BenchProviderImpl impl = new BenchProviderImpl(providerId);
        ACTIVE_IMPL.set(impl);
        appModel.getDefaultModule()
                .getExtensionDirector()
                .getExtensionLoader(Filter.class)
                .addExtension("explicitFailInject", ExplicitFailFilter.class);
        ServiceConfig<BudgetBenchService> service = new ServiceConfig<>();
        service.setScopeModel(appModel.getDefaultModule());
        service.setRegistry(registry);
        service.setProtocol(protocol);
        service.setInterface(BudgetBenchService.class);
        service.setFilter("explicitFailInject");
        service.setRef(impl);
        service.export();

        try (ServerSocket serverSocket = new ServerSocket(controlPort, 16, InetAddress.getLoopbackAddress())) {
            boolean running = true;
            while (running) {
                try (Socket client = serverSocket.accept();
                        BufferedReader reader = new BufferedReader(
                                new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
                        BufferedWriter writer = new BufferedWriter(
                                new OutputStreamWriter(client.getOutputStream(), StandardCharsets.UTF_8))) {
                    String line = reader.readLine();
                    if (line == null) {
                        continue;
                    }
                    if ("PING".equals(line)) {
                        writer.write("PONG\n");
                        writer.flush();
                    } else if (line.startsWith("SLOW_MODE ")) {
                        impl.setSlowMode(line.substring("SLOW_MODE ".length()).trim());
                        writer.write("OK\n");
                        writer.flush();
                    } else if (line.startsWith("HEALTHY_MODE ")) {
                        impl.setHealthyMode(
                                line.substring("HEALTHY_MODE ".length()).trim());
                        writer.write("OK\n");
                        writer.flush();
                    } else if ("RESET".equals(line)) {
                        impl.reset();
                        writer.write("OK\n");
                        writer.flush();
                    } else if ("STATS".equals(line)) {
                        for (Map.Entry<String, AtomicInteger> e : impl.slowReceivedById.entrySet()) {
                            writer.write(
                                    "SLOW " + e.getKey() + " " + e.getValue().get() + "\n");
                        }
                        for (Map.Entry<String, AtomicInteger> e : impl.healthyReceivedById.entrySet()) {
                            writer.write(
                                    "HEALTHY " + e.getKey() + " " + e.getValue().get() + "\n");
                        }
                        for (String id : impl.slowCompletedAfterSleep) {
                            writer.write("TIMED_OUT_COMPLETED " + id + "\n");
                        }
                        writer.write("END\n");
                        writer.flush();
                    } else if ("STOP".equals(line)) {
                        writer.write("BYE\n");
                        writer.flush();
                        running = false;
                    }
                } catch (IOException ignored) {
                    // ignore transient probe socket disconnect
                }
            }
        } finally {
            service.unexport();
            frameworkModel.destroy();
        }
        System.exit(0);
    }
}
