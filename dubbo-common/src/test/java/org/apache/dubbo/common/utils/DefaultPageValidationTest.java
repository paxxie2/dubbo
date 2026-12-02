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

import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static java.util.Arrays.asList;

/**
 * Validation and boundary tests for {@link DefaultPage}.
 */
class DefaultPageValidationTest {

    @Test
    void testNegativeRequestOffset() {
        List<Integer> data = asList(1, 2, 3);
        Assertions.assertThrows(IllegalArgumentException.class, () -> new DefaultPage<>(-1, 10, data, data.size()));
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> new DefaultPage<>(Integer.MIN_VALUE, 10, data, data.size()));
    }

    @Test
    void testNegativeTotalSize() {
        List<Integer> data = asList(1, 2, 3);
        Assertions.assertThrows(IllegalArgumentException.class, () -> new DefaultPage<>(0, 10, data, -1));
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> new DefaultPage<>(0, 10, data, Integer.MIN_VALUE));
    }

    @Test
    void testHasNextOverflowBoundary() {
        DefaultPage<Integer> overflowPage = new DefaultPage<>(Integer.MAX_VALUE, 10, Collections.emptyList(), 5);
        Assertions.assertEquals(Integer.MAX_VALUE, overflowPage.getOffset());
        Assertions.assertEquals(10, overflowPage.getPageSize());
        Assertions.assertEquals(5, overflowPage.getTotalSize());
        Assertions.assertEquals(1, overflowPage.getTotalPages());
        Assertions.assertFalse(overflowPage.hasNext());

        DefaultPage<Integer> maxValuesPage =
                new DefaultPage<>(Integer.MAX_VALUE, Integer.MAX_VALUE, Collections.emptyList(), Integer.MAX_VALUE);
        Assertions.assertEquals(1, maxValuesPage.getTotalPages());
        Assertions.assertFalse(maxValuesPage.hasNext());

        DefaultPage<Integer> exactBoundaryPage =
                new DefaultPage<>(Integer.MAX_VALUE - 1, 1, Collections.emptyList(), Integer.MAX_VALUE);
        Assertions.assertEquals(Integer.MAX_VALUE, exactBoundaryPage.getTotalPages());
        Assertions.assertFalse(exactBoundaryPage.hasNext());

        DefaultPage<Integer> hasNextNearMaxPage =
                new DefaultPage<>(Integer.MAX_VALUE - 2, 1, Collections.emptyList(), Integer.MAX_VALUE);
        Assertions.assertTrue(hasNextNearMaxPage.hasNext());
    }

    @Test
    void testZeroTotalSize() {
        DefaultPage<Integer> emptyPage = new DefaultPage<>(0, 10, Collections.emptyList(), 0);
        Assertions.assertEquals(0, emptyPage.getOffset());
        Assertions.assertEquals(10, emptyPage.getPageSize());
        Assertions.assertEquals(0, emptyPage.getTotalSize());
        Assertions.assertEquals(0, emptyPage.getTotalPages());
        Assertions.assertTrue(emptyPage.getData().isEmpty());
        Assertions.assertFalse(emptyPage.hasData());
        Assertions.assertFalse(emptyPage.hasNext());

        DefaultPage<Integer> offsetWithZeroTotal = new DefaultPage<>(5, 10, Collections.emptyList(), 0);
        Assertions.assertEquals(0, offsetWithZeroTotal.getTotalPages());
        Assertions.assertFalse(offsetWithZeroTotal.hasNext());
    }

    @Test
    void testValidPaginationInvariants() {
        List<Integer> data = asList(1, 2, 3, 4, 5);

        DefaultPage<Integer> firstPage = new DefaultPage<>(0, 2, data.subList(0, 2), data.size());
        Assertions.assertEquals(0, firstPage.getOffset());
        Assertions.assertEquals(2, firstPage.getPageSize());
        Assertions.assertEquals(5, firstPage.getTotalSize());
        Assertions.assertEquals(3, firstPage.getTotalPages());
        Assertions.assertTrue(firstPage.hasNext());

        DefaultPage<Integer> lastPage = new DefaultPage<>(4, 2, data.subList(4, 5), data.size());
        Assertions.assertEquals(4, lastPage.getOffset());
        Assertions.assertEquals(2, lastPage.getPageSize());
        Assertions.assertEquals(5, lastPage.getTotalSize());
        Assertions.assertEquals(3, lastPage.getTotalPages());
        Assertions.assertFalse(lastPage.hasNext());
    }
}
