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

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PairTest {

    @Test
    void testToMapWithNullCollection() {
        Map<String, Integer> result = Pair.toMap((Collection<Pair<String, Integer>>) null);
        assertTrue(result.isEmpty());
    }

    @Test
    void testToMapWithNullArray() {
        Map<String, Integer> result = Pair.toMap((Pair<String, Integer>[]) null);
        assertTrue(result.isEmpty());
    }

    @Test
    void testToMapWithEmptyCollection() {
        Map<String, Integer> result = Pair.toMap(Collections.<Pair<String, Integer>>emptyList());
        assertTrue(result.isEmpty());
    }

    @Test
    void testToMapSkipsNullElementsInCollection() {
        Map<String, Integer> result = Pair.toMap(Arrays.asList(Pair.of("a", 1), null, Pair.of("b", 2), null));
        assertEquals(2, result.size());
        assertEquals(1, result.get("a"));
        assertEquals(2, result.get("b"));
    }

    @Test
    void testToMapSkipsNullElementsInVarargs() {
        Map<String, Integer> result = Pair.toMap(Pair.of("a", 1), null, Pair.of("b", 2));
        assertEquals(2, result.size());
        assertEquals(1, result.get("a"));
        assertEquals(2, result.get("b"));
    }

    @Test
    void testToMapWithOnlyNullElements() {
        Map<String, Integer> result = Pair.toMap(Collections.<Pair<String, Integer>>singletonList(null));
        assertTrue(result.isEmpty());
    }
}
