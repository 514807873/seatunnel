/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.api.table.type;

/**
 * 在同一次调用链上区分 CDC 快照读取和日志变更。
 * 快照插入与日志插入在 Flink 里都是 INSERT，这个标记不进入行数据。
 * 日志里的插入、更新、删除标成 LOG，写入端会立刻提交。
 */
public final class CdcInsertOrigin {

    public enum Origin {
        SNAPSHOT,
        LOG
    }

    private static final ThreadLocal<Origin> CURRENT = new ThreadLocal<>();

    private CdcInsertOrigin() {}

    public static Origin get() {
        return CURRENT.get();
    }

    public static void set(Origin origin) {
        CURRENT.set(origin);
    }

    /**
     * 恢复调用前的标记。传入 null 时清除，避免串到下一条记录。
     */
    public static void restore(Origin previous) {
        if (previous == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(previous);
        }
    }

    public static boolean isLog() {
        return CURRENT.get() == Origin.LOG;
    }
}
