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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;

import org.apache.commons.lang3.tuple.Pair;

import lombok.NonNull;
import lombok.RequiredArgsConstructor;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

@RequiredArgsConstructor
public class BufferReducedBatchStatementExecutor
        implements JdbcBatchStatementExecutor<SeaTunnelRow> {
    @NonNull private final JdbcBatchStatementExecutor<SeaTunnelRow> upsertExecutor;
    @NonNull private final JdbcBatchStatementExecutor<SeaTunnelRow> deleteExecutor;
    @NonNull private final Function<SeaTunnelRow, SeaTunnelRow> keyExtractor;
    @NonNull private final Function<SeaTunnelRow, SeaTunnelRow> valueTransform;

    @NonNull private final LinkedHashMap<SeaTunnelRow, Pair<RowKind, SeaTunnelRow>> buffer =
            new LinkedHashMap<>();

    private JdbcBatchStatementExecutor<SeaTunnelRow> insertExecutor;

    /**
     * Oracle 无 LOB 时，INSERT 走独立的批写，UPDATE_AFTER 仍走 upsert。
     */
    public void setInsertExecutor(JdbcBatchStatementExecutor<SeaTunnelRow> insertExecutor) {
        this.insertExecutor = insertExecutor;
    }

    @Override
    public void prepareStatements(Connection connection) throws SQLException {
        upsertExecutor.prepareStatements(connection);
        deleteExecutor.prepareStatements(connection);
        if (insertExecutor != null) {
            insertExecutor.prepareStatements(connection);
        }
    }

    @Override
    public void addToBatch(SeaTunnelRow record) throws SQLException {
        if (RowKind.UPDATE_BEFORE.equals(record.getRowKind())) {
            return;
        }

        SeaTunnelRow key = keyExtractor.apply(record);
        SeaTunnelRow value = valueTransform.apply(record);
        buffer.put(key, Pair.of(record.getRowKind(), value));
    }

    @Override
    public void executeBatch() throws SQLException {
        Integer previousKind = null;
        Set<Map.Entry<SeaTunnelRow, Pair<RowKind, SeaTunnelRow>>> entrySet = buffer.entrySet();
        for (Map.Entry<SeaTunnelRow, Pair<RowKind, SeaTunnelRow>> entry : entrySet) {
            int currentKind = statementKind(entry.getValue().getKey());
            if (previousKind != null && previousKind != currentKind) {
                flushKind(previousKind);
            }
            if (currentKind == INSERT_KIND) {
                insertExecutor.addToBatch(entry.getValue().getValue());
            } else if (currentKind == UPSERT_KIND) {
                upsertExecutor.addToBatch(entry.getValue().getValue());
            } else {
                deleteExecutor.addToBatch(entry.getKey());
            }
            previousKind = currentKind;
        }

        if (previousKind != null) {
            flushKind(previousKind);
        }
        buffer.clear();
    }

    @Override
    public void closeStatements() throws SQLException {
        if (!buffer.isEmpty()) {
            executeBatch();
        }
        upsertExecutor.closeStatements();
        deleteExecutor.closeStatements();
        if (insertExecutor != null) {
            insertExecutor.closeStatements();
        }
    }

    private static final int DELETE_KIND = 0;
    private static final int UPSERT_KIND = 1;
    private static final int INSERT_KIND = 2;

    private int statementKind(RowKind rowKind) {
        if (RowKind.DELETE.equals(rowKind) || RowKind.UPDATE_BEFORE.equals(rowKind)) {
            return DELETE_KIND;
        }
        if (RowKind.INSERT.equals(rowKind) && insertExecutor != null) {
            return INSERT_KIND;
        }
        if (RowKind.INSERT.equals(rowKind) || RowKind.UPDATE_AFTER.equals(rowKind)) {
            return UPSERT_KIND;
        }
        throw new JdbcConnectorException(
                CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION, "Unsupported rowKind: " + rowKind);
    }

    private void flushKind(int kind) throws SQLException {
        if (kind == INSERT_KIND) {
            insertExecutor.executeBatch();
        } else if (kind == UPSERT_KIND) {
            upsertExecutor.executeBatch();
        } else {
            deleteExecutor.executeBatch();
        }
    }
}
