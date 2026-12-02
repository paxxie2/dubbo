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
package org.apache.dubbo.common.utils;

import java.net.UnknownHostException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class CIDRUtilsValidationTest {

    @Test
    void testInvalidCidrInputs() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils(null));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils(""));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils("   "));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils("192.168.1.0"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils("192.168.1.0/-1"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils("192.168.1.0/33"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils("2001:db8::/-1"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CIDRUtils("2001:db8::/129"));
    }

    @Test
    void testValidBoundaryPrefixes() throws UnknownHostException {
        CIDRUtils ipv4Zero = new CIDRUtils("0.0.0.0/0");
        Assertions.assertEquals("0.0.0.0", ipv4Zero.getNetworkAddress());
        Assertions.assertEquals("255.255.255.255", ipv4Zero.getBroadcastAddress());
        Assertions.assertTrue(ipv4Zero.isInRange("0.0.0.0"));
        Assertions.assertTrue(ipv4Zero.isInRange("192.168.1.1"));
        Assertions.assertTrue(ipv4Zero.isInRange("255.255.255.255"));

        CIDRUtils ipv4Host = new CIDRUtils("192.168.1.1/32");
        Assertions.assertEquals("192.168.1.1", ipv4Host.getNetworkAddress());
        Assertions.assertEquals("192.168.1.1", ipv4Host.getBroadcastAddress());
        Assertions.assertTrue(ipv4Host.isInRange("192.168.1.1"));
        Assertions.assertFalse(ipv4Host.isInRange("192.168.1.2"));

        CIDRUtils ipv6Zero = new CIDRUtils("::/0");
        Assertions.assertEquals("0:0:0:0:0:0:0:0", ipv6Zero.getNetworkAddress());
        Assertions.assertEquals("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff", ipv6Zero.getBroadcastAddress());
        Assertions.assertTrue(ipv6Zero.isInRange("::"));
        Assertions.assertTrue(ipv6Zero.isInRange("2001:db8::1"));
        Assertions.assertTrue(ipv6Zero.isInRange("ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"));

        CIDRUtils ipv6Host = new CIDRUtils("2001:db8::1/128");
        Assertions.assertEquals("2001:db8:0:0:0:0:0:1", ipv6Host.getNetworkAddress());
        Assertions.assertEquals("2001:db8:0:0:0:0:0:1", ipv6Host.getBroadcastAddress());
        Assertions.assertTrue(ipv6Host.isInRange("2001:db8::1"));
        Assertions.assertFalse(ipv6Host.isInRange("2001:db8::2"));
    }
}
