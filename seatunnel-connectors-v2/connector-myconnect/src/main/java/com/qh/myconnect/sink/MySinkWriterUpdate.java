package com.qh.myconnect.sink;

import com.alibaba.fastjson2.JSONWriter;
import com.qh.myconnect.config.MidCount;
import com.qh.myconnect.config.QualityFieldRule;
import com.qh.myconnect.config.SubTaskStatus;
import com.qh.myconnect.converter.CodeConverter;
import com.qh.myconnect.dialect.ClickHouse.ClickHouseDialect;
import com.qh.myconnect.dialect.trino.TrinoDialect;
import com.xjgreat.quality.checker.common.check.RuleChecker;
import com.xjgreat.quality.checker.common.check.SimpleRuleChecker;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;
import com.alibaba.fastjson2.JSON;
import com.qh.myconnect.config.JdbcSinkConfig;
import com.qh.myconnect.config.PreConfig;
import com.qh.myconnect.config.SeaTunnelJobsHistoryErrorRecord;
import com.qh.myconnect.config.StatisticalLog;
import com.qh.myconnect.config.Util;
import com.qh.myconnect.converter.ColumnMapper;
import com.qh.myconnect.dialect.JdbcDialect;
import com.qh.myconnect.dialect.JdbcDialectFactory;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Slf4j
public class MySinkWriterUpdate extends AbstractSinkWriter<SeaTunnelRow, Void> {
    private final SeaTunnelRowType sourceRowType;
    private final Context context;
    private final List<SeaTunnelRow> cld = new ArrayList<>();
    private final MidCount midCount = new MidCount();
    private final JdbcSinkConfig jdbcSinkConfig;
    private final JobContext jobContext;

    private final JdbcDialect jdbcDialect;

    private final LocalDateTime startTime;
    private final Map<String, String> metaDataHash;

    private final Connection conn;

    private final String table;
    private final List<ColumnMapper> columnMappers = new ArrayList<>();

    private SeaTunnelRowType sinkTableRowType;

    private final Util util = new Util();
    private final PreConfig preConfig;
    private RuleChecker ruleChecker = null;
    private final Integer currentTaskId;

    private final Set sqlErrorType = new HashSet();
    private final String tmpTable;
    /** ClickHouse 直接覆盖插入：整行直插目标表，无临时表、无删除/比对/合并插入 */
    private final boolean directInsert;
    private Set<String> ignoreColumns = new HashSet<>();

    public MySinkWriterUpdate(SeaTunnelRowType seaTunnelRowType, Context context, ReadonlyConfig config, JobContext jobContext, LocalDateTime startTime) throws SQLException {
        this.jobContext = jobContext;
        this.sourceRowType = seaTunnelRowType;
        this.context = context;
        this.currentTaskId = context.getIndexOfSubtask();
        log.info("currentTaskId:" + this.currentTaskId);
        this.jdbcSinkConfig = JdbcSinkConfig.of(config);
        this.tmpTable = "XJ$_" + this.jdbcSinkConfig.getTable();
        this.table = this.jdbcSinkConfig.getTable();
        this.preConfig = jdbcSinkConfig.getPreConfig();
        if (preConfig != null && preConfig.getIgnoreTstamp()) {
            ignoreColumns.add("TSTAMP");
        }
        if (jdbcSinkConfig.isOpenQuality()) {
            ruleChecker = SimpleRuleChecker.newInstance();
        }
        if (preConfig != null && preConfig.getIgnoreColumns() != null) {
            ignoreColumns.addAll(preConfig.getIgnoreColumns());
        }
        this.startTime = startTime;
        this.jdbcDialect = JdbcDialectFactory.getJdbcDialect(this.jdbcSinkConfig.getDbType());
        this.directInsert = this.jdbcDialect instanceof ClickHouseDialect
                && this.preConfig != null && this.preConfig.isDontCompare();
        this.conn = util.getConnection(this.jdbcSinkConfig);
        log.info("MySinkWriterUpdate 初始化: table={}, dbType={}, directInsert={}, dontCompare={}, insertMode={}, incrementMode={}, batchSize={}",
                this.table, this.jdbcSinkConfig.getDbType(), this.directInsert,
                this.preConfig == null ? null : this.preConfig.isDontCompare(),
                this.preConfig == null ? null : this.preConfig.getInsertMode(),
                this.preConfig == null ? null : this.preConfig.getIncrementMode(),
                this.jdbcSinkConfig.getBatchSize());
        if (jdbcDialect instanceof TrinoDialect) {
            try (Statement statement = conn.createStatement()) {
                String setSessionQuery = "SET SESSION hive.insert_existing_partitions_behavior = 'APPEND'";
                statement.execute(setSessionQuery);
                this.conn.setAutoCommit(true);
            } catch (Exception e) {
                throw new RuntimeException("Failed to set session", e);
            }
        }
        else this.conn.setAutoCommit(jdbcDialect instanceof ClickHouseDialect);
        this.sinkTableRowType = util.initTableField(conn, this.jdbcDialect, this.jdbcSinkConfig);
        this.initColumnMappers(this.jdbcSinkConfig, this.sourceRowType, this.sinkTableRowType, conn);
        String sqlQuery = jdbcDialect.getSinkQueryUpdate(this.columnMappers, 0, jdbcSinkConfig);
        PreparedStatement preparedStatementQuery = conn.prepareStatement(sqlQuery);
        ResultSet resultSet = preparedStatementQuery.executeQuery();
        ResultSetMetaData metaData = resultSet.getMetaData();
        Map<String, String> metaDataHash = new HashMap<>();
        for (int i = 0; i < metaData.getColumnCount(); i++) {
            metaDataHash.put(metaData.getColumnName(i + 1), metaData.getColumnTypeName(i + 1));
        }
        this.metaDataHash = metaDataHash;
        if (!(jdbcDialect instanceof ClickHouseDialect)) {
            conn.commit();
        }
    }

    @Override
    public void write(SeaTunnelRow element) throws IOException {
        List<ColumnMapper> needDecodeColumnMappers =
                this.columnMappers.stream().filter(x -> x.getDecodeConverter() != null).collect(Collectors.toList());
        for (ColumnMapper needDecodeColumnMapper : needDecodeColumnMappers) {
            element.setField(needDecodeColumnMapper.getSourceRowPosition(),
                    needDecodeColumnMapper.getDecodeConverter().apply(element.getField(needDecodeColumnMapper.getSourceRowPosition())));
        }
        midCount.setWriteCount(midCount.getWriteCount() + 1);
        if (this.jdbcSinkConfig.isOpenQuality()) {
            List<QualityFieldRule> rules = this.jdbcSinkConfig.getQualityFieldRule();
            boolean bo = false;
            for (QualityFieldRule rule : rules) {
                Integer sourceRowPosition = columnMappers.stream()
                        .filter(x -> x.getSinkColumnName().equalsIgnoreCase(rule.getColumnName()))
                        .findAny()
                        .get()
                        .getSourceRowPosition();
                Object field = element.getField(sourceRowPosition);
                try {
                    bo = SimpleRuleChecker.checkAssert(ruleChecker, rule.getTableinfoId(), rule.getFieldinfoId(), field);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
                if (bo) {
                    midCount.plusQualityCount();
                    return;
                }
            }
        }
        this.cld.add(element);
        if (midCount.getWriteCount() % this.jdbcSinkConfig.getBatchSize() == 0 || this.jobContext.getJobMode().equals(JobMode.STREAMING)) {
            this.insertToDb();
            cld.clear();
        }
    }

    @Override
    public void close() {
        try {
            this.insertToDb();
            statisticalResults(conn);
            conn.close();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public void insertToDb() {
        String sql = null;
        try {
            List<String> columns = this.columnMappers.stream().map(ColumnMapper::getSinkColumnName).collect(Collectors.toList());
            List<String> values = this.columnMappers.stream().map(x -> x.getValueSupplier().get()).collect(Collectors.toList());
            sql = directInsert
                    ? jdbcDialect.insertTableSql(this.jdbcSinkConfig, columns, values)
                    : jdbcDialect.insertTmpTableSql(this.jdbcSinkConfig, columns, values);
            log.info("insertToDb: directInsert={}, 写入表={}, 本批行数={}, sql={}", directInsert, directInsert ? this.table : this.tmpTable, this.cld.size(), sql);
            boolean hasError = false;
            try (PreparedStatement psUpsert = conn.prepareStatement(sql)) {
                for (SeaTunnelRow seaTunnelRow : this.cld) {
                    if (seaTunnelRow != null) {
                        for (int i = 0; i < this.columnMappers.size(); i++) {
                            Integer valueIndex = this.columnMappers.get(i).getSourceRowPosition();
                            Object field = this.columnMappers.get(i).getConverter().apply(seaTunnelRow.getField(valueIndex));
                            String column = columns.get(i);
                            String dbType = metaDataHash.get(column);
                            jdbcDialect.setPreparedStatementValueByDbType(
                                    i + 1, psUpsert, dbType, util.toSinkBindValue(field, this.jdbcSinkConfig, dbType));
                        }
                        try {
                            psUpsert.addBatch();
                        } catch (SQLException e) {
                            hasError = true;
                            break;
                        }
                    }
                }
                if (hasError) {
                    throw new RuntimeException();
                }
                psUpsert.executeBatch();
                if (!(jdbcDialect instanceof ClickHouseDialect)) {
                    conn.commit();
                }
                psUpsert.clearBatch();
            }
        } catch (Exception e) {
            log.error("错误sql:" + sql);
            String stackTrace = ExceptionUtils.getStackTrace(e);
            if (StringUtils.isNotEmpty(stackTrace)) {
                log.info("错误原因:" + stackTrace);
            }
            else {
                log.info("错误原因:" + e.getMessage());
            }
            try {
                if (!(jdbcDialect instanceof ClickHouseDialect)) {
                    conn.rollback();
                }
            } catch (SQLException ex) {
                throw new RuntimeException(ex);
            }
            insertToDbOneByOne();
        }
    }

    private void statisticalResults(Connection conn) throws Exception {
        try {
            SubTaskStatus subTaskStatus = new SubTaskStatus();
            subTaskStatus.setFlinkJobId(this.jobContext.getJobId());
            subTaskStatus.setDataSourceId(this.jdbcSinkConfig.getDbDatasourceId());
            subTaskStatus.setDbSchema(this.jdbcSinkConfig.getDbSchema());
            subTaskStatus.setTableName(this.jdbcSinkConfig.getTable());
            subTaskStatus.setSubtaskIndexId(this.currentTaskId + "");
            subTaskStatus.setStatus("done");
            util.setSubTaskStatus(subTaskStatus);
            List<SubTaskStatus> subTaskStatus1 = util.getSubTaskStatus(subTaskStatus);
            int done = (int) subTaskStatus1.stream().filter(x -> !x.getStatus().equalsIgnoreCase("done")).count();
            log.info("subTaskStatus:" + done);
            if (directInsert) {
                midCount.setInsertCount(midCount.getWriteCount());
                log.info("ClickHouse 直接覆盖插入：数据已直插目标表 " + this.table + "，跳过删除/比对/合并插入");
                log.info("直插计数明细: writeCount={}, qualityCount={}, errorCount={}, insertCount={}, updateCount={}, deleteCount={}, keepCount={}",
                        midCount.getWriteCount(), midCount.getQualityCount(), midCount.getErrorCount(),
                        midCount.getInsertCount(), midCount.getUpdateCount(), midCount.getDeleteCount(), midCount.getKeepCount());
            }
            if (done == 0 && !directInsert) {
                log.info("走临时表合并路径: table={}, tmpTable={}, openDelete={}, dontCompare={}, autoTimestampReady={}, recordOperateReady={}",
                        this.table, this.tmpTable, preConfig.isOpenDelete(), preConfig.isDontCompare(),
                        preConfig.isAutoTimestampReady(), preConfig.isRecordOperateReady());
                prepareAutoTimestamp(conn);
                List<ColumnMapper> ucColumns =
                        this.columnMappers.stream()
                                .filter(ColumnMapper::isUc)
                                .collect(Collectors.toList());
                //处理删除数据
                log.info("开始处理删除数据");
                {
                    if (preConfig.isOpenDelete()) {
                        long del = 0;
                        if (StringUtils.isNoneBlank(this.jdbcSinkConfig.getDbSchema())) {
                            del =
                                    this.jdbcDialect.deleteData(
                                            conn,
                                            this.jdbcSinkConfig.getDbSchema() + "." + table,
                                            this.jdbcSinkConfig.getDbSchema() + "." + tmpTable,
                                            ucColumns);
                        }
                        else if (StringUtils.isNoneBlank(this.jdbcSinkConfig.getPreConfig().getClusterName())) {
                            del =
                                    this.jdbcDialect.deleteDataOnCluster(
                                            conn,
                                            table,
                                            tmpTable,
                                            ucColumns,
                                            this.jdbcSinkConfig.getPreConfig().getClusterName());
                        }
                        else {
                            del = this.jdbcDialect.deleteData(conn, table, tmpTable, ucColumns);
                        }
                        if (!(jdbcDialect instanceof ClickHouseDialect)) {
                            conn.commit();
                        }
                        midCount.setDeleteCount(del + midCount.getDeleteCount());
                    }
                    else if (!preConfig.isDontCompare()
                            && preConfig.isAutoTimestampReady()
                            && preConfig.isRecordOperateReady()) {
                            jdbcDialect.deleteReInsertData(conn, table, tmpTable, ucColumns, jdbcSinkConfig);
                            long del = 0;
                            if (StringUtils.isNoneBlank(this.jdbcSinkConfig.getDbSchema())) {
                                del =
                                        this.jdbcDialect.deleteDataLogic(
                                                conn,
                                                this.jdbcSinkConfig.getDbSchema() + "." + table,
                                                this.jdbcSinkConfig.getDbSchema() + "." + tmpTable,
                                                ucColumns,
                                                this.preConfig);
                            }
                            else if (StringUtils.isNoneBlank(this.jdbcSinkConfig.getPreConfig().getClusterName())) {
                                del =
                                        this.jdbcDialect.deleteDataOnClusterLogic(
                                                conn,
                                                table,
                                                tmpTable,
                                                ucColumns,
                                                this.jdbcSinkConfig.getPreConfig().getClusterName(),
                                                this.preConfig
                                        );
                            }
                            else {
                                del = this.jdbcDialect.deleteDataLogic(conn, table, tmpTable, ucColumns, this.preConfig);
                            }
                            if (!(jdbcDialect instanceof ClickHouseDialect)) {
                                conn.commit();
                            }
                            midCount.setDeleteCount(del + midCount.getDeleteCount());
                        }
                    if (!(jdbcDialect instanceof ClickHouseDialect)) {
                        conn.commit();
                    }
                }
                log.info("删除数据处理完毕");
                //开启不对比数据的 直接覆盖插入数据
                if (preConfig.isDontCompare()) {
                    List<String> pkNames = ucColumns.stream().map(ColumnMapper::getSinkColumnName).collect(Collectors.toList());
                    midCount.setUpdateCount(this.jdbcDialect.countTempRows(conn, jdbcSinkConfig, tmpTable, pkNames, true));
                    midCount.setInsertCount(this.jdbcDialect.countTempRows(conn, jdbcSinkConfig, tmpTable, pkNames, false));
                    if (StringUtils.isNoneBlank(this.jdbcSinkConfig.getDbSchema())) {
                        this.jdbcDialect.deleteDataInUc(
                                conn,
                                this.jdbcSinkConfig.getDbSchema() + "." + table,
                                this.jdbcSinkConfig.getDbSchema() + "." + tmpTable,
                                ucColumns);
                    }
                    else {
                        this.jdbcDialect.deleteDataInUc(conn, table, tmpTable, ucColumns);
                    }

                }
                else {
                    log.info("开始对比数据");
                    compareTables(this.table);
                    log.info("数据对比完毕");
                }
                //处理新增数据
                log.info("处理新增数据");
                {
                    List<String> columns = this.columnMappers.stream().map(ColumnMapper::getSinkColumnName).collect(Collectors.toList());
                    List<String> ucs =
                            columnMappers.stream().filter(ColumnMapper::isUc).map(ColumnMapper::getSinkColumnName).collect(Collectors.toList());
                    if (!preConfig.isDontCompare()) {
                    String insertSqlCount =
                            this.jdbcDialect.insertDataCount(jdbcSinkConfig, tmpTable, ucs);
                    ResultSet resultSet = conn.createStatement().executeQuery(insertSqlCount);
                    resultSet.next();
                    midCount.setInsertCount(resultSet.getLong(1));
                        resultSet.close();
                    }
                    String insertSql = this.jdbcDialect.insertData(jdbcSinkConfig, tmpTable, columns, ucs);
                    log.info("插入数据执行的sql：" + insertSql);
                    conn.createStatement().execute(insertSql);
                    if (!(jdbcDialect instanceof ClickHouseDialect)) {
                        conn.commit();
                    }
                }
                log.info("新增数据处理完毕");
            }

        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        StatisticalLog statisticalLog = new StatisticalLog();
        LocalDateTime endTime = LocalDateTime.now();
        statisticalLog.setFlinkJobId(this.jobContext.getJobId());
        statisticalLog.setDataSourceId(this.jdbcSinkConfig.getDbDatasourceId());
        if (this.jdbcSinkConfig.getDbSchema() != null) {
            statisticalLog.setDbSchema(this.jdbcSinkConfig.getDbSchema());
        }
        statisticalLog.setTableName(this.jdbcSinkConfig.getTable());
        statisticalLog.setWriteCount(midCount.getWriteCount());
        statisticalLog.setQualityCount(midCount.getQualityCount());
        statisticalLog.setModifyCount(midCount.getUpdateCount());
        statisticalLog.setDeleteCount(midCount.getDeleteCount());
        statisticalLog.setInsertCount(midCount.getInsertCount());
        statisticalLog.setKeepCount(midCount.getKeepCount());
        statisticalLog.setErrorCount(midCount.getErrorCount());
        statisticalLog.setStartTime(startTime);
        statisticalLog.setEndTime(endTime);
        util.insertLog(statisticalLog);
    }

    private void insertToDbOneByOne() {
        log.info("insertToDbOneByOne: 批量失败转逐行, directInsert={}, 写入表={}, 行数={}", directInsert, directInsert ? this.table : this.tmpTable, this.cld.size());
        try {
            List<String> columns = this.columnMappers.stream().map(ColumnMapper::getSinkColumnName).collect(Collectors.toList());
            List<String> values = this.columnMappers.stream().map(x -> x.getValueSupplier().get()).collect(Collectors.toList());
            String sql = directInsert
                    ? jdbcDialect.insertTableSql(this.jdbcSinkConfig, columns, values)
                    : jdbcDialect.insertTmpTableSql(this.jdbcSinkConfig, columns, values);
            for (SeaTunnelRow seaTunnelRow : this.cld) {
                if (seaTunnelRow != null) {
                    try (PreparedStatement psUpsert = conn.prepareStatement(sql)) {
                        for (int i = 0; i < this.columnMappers.size(); i++) {
                            Integer valueIndex = this.columnMappers.get(i).getSourceRowPosition();
                            Object field = this.columnMappers.get(i).getConverter().apply(seaTunnelRow.getField(valueIndex));
                            String column = columns.get(i);
                            String dbType = metaDataHash.get(column);
                            jdbcDialect.setPreparedStatementValueByDbType(
                                    i + 1, psUpsert, dbType, util.toSinkBindValue(field, this.jdbcSinkConfig, dbType));
                        }
                        try {
                            psUpsert.addBatch();
                            psUpsert.executeBatch();
                            if (!(jdbcDialect instanceof ClickHouseDialect)) {
                                conn.commit();
                            }
                            psUpsert.clearBatch();
                            psUpsert.close();
                        } catch (SQLException ee) {
                            midCount.setErrorCount(midCount.getErrorCount() + 1);
                            if (this.jobContext.getIsRecordErrorData() == 1 && midCount.getErrorCount() <= this.jobContext.getMaxRecordNumber() && !sqlErrorType.contains(ee.getMessage())) {
                                LinkedHashMap<String, Object> jsonObject = new LinkedHashMap<>();
                                for (int i = 0; i < this.columnMappers.size(); i++) {
                                    jsonObject.put(this.columnMappers.get(i).getSourceColumnName(), seaTunnelRow.getField(i));
                                }
                                log.info("错误数据" + JSON.toJSONString(jsonObject, JSONWriter.Feature.WriteMapNullValue,
                                        JSONWriter.Feature.WriteNullListAsEmpty));
                                log.info("错误原因" + ee.getMessage());
                                SeaTunnelJobsHistoryErrorRecord errorRecord = new SeaTunnelJobsHistoryErrorRecord();
                                errorRecord.setFlinkJobId(this.jobContext.getJobId());
                                errorRecord.setDataSourceId(jdbcSinkConfig.getDbDatasourceId());
                                errorRecord.setDbSchema(jdbcSinkConfig.getDbSchema());
                                errorRecord.setTableName(jdbcSinkConfig.getTable());
                                errorRecord.setErrorData(JSON.toJSONString(jsonObject, JSONWriter.Feature.WriteMapNullValue, JSONWriter.Feature.WriteNullListAsEmpty));
                                errorRecord.setErrorMessage(ExceptionUtils.getStackTrace(ee));
                                sqlErrorType.add(ee.getMessage());
                                try {
                                    util.insertErrorData(errorRecord);
                                } catch (Exception ex) {
                                    throw new RuntimeException(ex);
                                }
                            }
                        } finally {
                            if (!(jdbcDialect instanceof ClickHouseDialect)) {
                                conn.commit();
                            }
                        }
                    }
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private boolean containsAtLeastTwoDotsRegex(String str) {
        Pattern pattern = Pattern.compile("\\..*\\.");
        Matcher matcher = pattern.matcher(str);
        return matcher.find();
    }

    private void initColumnMappers(JdbcSinkConfig jdbcSinkConfig, SeaTunnelRowType sourceRowType, SeaTunnelRowType sinkTableRowType, Connection conn) throws SQLException {
        Map<String, String> fieldMapper = jdbcSinkConfig.getFieldMapper();
        Map<String, String> codeMapper = jdbcSinkConfig.getCodeMapper();
        Map<String, String> decodeMapper = jdbcSinkConfig.getDecodeMapper();
        Map<String, String> dmMap = new HashMap<>();
        List<String> allDms = new ArrayList<>();
        if (codeMapper != null) {
            allDms = codeMapper.values().stream().filter(x -> x.startsWith("DM")).distinct().collect(Collectors.toList());
        }
        for (String allDm : allDms) {
            String[] split = allDm.split("\\.");
            String sql = String.format("select %s,%s from %s", split[2], split[3], split[1]);
            try (Connection con = util.getPanguConnection(); Statement stmt = con.createStatement()) {
                ResultSet rs = stmt.executeQuery(sql);
                while (rs.next()) {
                    dmMap.put(allDm + "." + rs.getString(split[2]), rs.getString(split[3]));
                }
            }
        }
        ResultSetMetaData sinkMetaData = this.jdbcDialect.getResultSetMetaData(conn, jdbcSinkConfig);
        Map<String, String> sinkColumnDbTypes = new HashMap<>();
        for (int i = 0; i < sinkMetaData.getColumnCount(); i++) {
            sinkColumnDbTypes.put(sinkMetaData.getColumnName(i + 1).toLowerCase(), sinkMetaData.getColumnTypeName(i + 1));
        }
        fieldMapper.forEach((sourceColumnName, targetColumnName) -> {
            CodeConverter converter = new CodeConverter();
            if (codeMapper != null) {
                String any = codeMapper.get(targetColumnName) == null ? codeMapper.get(sourceColumnName) : codeMapper.get(targetColumnName);
                if (any != null) {
                    if (any.startsWith("ENCRYPT.") && containsAtLeastTwoDotsRegex(any)) {
                        converter = new CodeConverter(targetColumnName, any.split("\\.")[2]);
                    }
                }
            }
            converter.setDmMap(dmMap);
            ColumnMapper columnMapper = new ColumnMapper();
            columnMapper.setSourceColumnName(sourceColumnName);
            columnMapper.setSourceRowPosition(sourceRowType.indexOf(sourceColumnName));
            String typeName = sourceRowType.getFieldType(sourceRowType.indexOf(sourceColumnName)).getTypeClass().getName();
            columnMapper.setSourceColumnTypeName(typeName);
            columnMapper.setSinkColumnName(targetColumnName);
            columnMapper.setSinkRowPosition(sinkTableRowType.indexOf(targetColumnName));
            String typeNameSK = sinkTableRowType.getFieldType(sinkTableRowType.indexOf(targetColumnName)).getTypeClass().getName();
            columnMapper.setSinkColumnTypeName(typeNameSK);
            for (String primaryKey : jdbcSinkConfig.getPrimaryKeys()) {
                if (primaryKey.equalsIgnoreCase(targetColumnName)) {
                    columnMapper.setUc(true);
                }
            }
            columnMapper.setSinkColumnDbType(sinkColumnDbTypes.get(targetColumnName.toLowerCase()));
            boolean blobToBase64 = Util.shouldBlobToBase64(
                    jdbcSinkConfig.getPreConfig(), jdbcSinkConfig.getDbType(), columnMapper.getSinkColumnDbType());
            converter.applyBlobConfig(blobToBase64, false);
            if (codeMapper != null) {
                String safeCode = codeMapper.get(targetColumnName) == null ? codeMapper.get(sourceColumnName) : codeMapper.get(targetColumnName);
                if (safeCode != null && StringUtils.isNoneBlank(safeCode)) {
                    if (safeCode.startsWith("DM")) {
                        columnMapper.setConverter(converter.dmConverter(safeCode));
                    }
                    else if (safeCode.startsWith("ENCRYPT")) {
                        columnMapper.setConverter(converter.encryptConverter(safeCode));
                    }
                    else if (safeCode.startsWith("FUNCTION.")) {
                        int dotIndex = safeCode.indexOf('.');
                        String function = safeCode.substring(dotIndex + 1);
                        columnMapper.setValueSupplier(() -> function.replace(":value", "?"));
                    }
                }
            }
            CodeConverter decodeConverter = new CodeConverter();
            if (decodeMapper != null) {
                String decode = decodeMapper.get(targetColumnName) == null ? decodeMapper.get(sourceColumnName) : decodeMapper.get(targetColumnName);
                if (decode != null) {
                    if (decode.startsWith("DECRYPT.") && containsAtLeastTwoDotsRegex(decode)) {
                        decodeConverter = new CodeConverter(targetColumnName, decode.split("\\.")[2]);
                    }
                    decodeConverter.applyBlobConfig(blobToBase64, false);
                    columnMapper.setDecodeConverter(decodeConverter.decryptConverter(decode));
                }
            }
            columnMappers.add(columnMapper);
        });
    }

    private void prepareAutoTimestamp(Connection conn) throws SQLException {
        preConfig.setAutoTimestampReady(false);
        preConfig.setRecordOperateReady(false);
        preConfig.setAutoTimestampLiteral(null);
        if (!preConfig.isAutoTimestamp()) {
            return;
        }
        String columnName = preConfig.getAutoTimestampColumnName();
        if (StringUtils.isBlank(columnName)) {
            log.warn("自动更新时间戳已跳过：未配置时间戳字段");
            return;
        }
        String columnType = jdbcDialect.probeColumnType(conn, jdbcSinkConfig, columnName);
        if (columnType == null) {
            log.warn("自动更新时间戳已跳过：目标表不存在字段 {}", columnName);
            return;
        }
        String formattedTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        preConfig.setAutoTimestampLiteral(jdbcDialect.buildAutoTimestampLiteral(columnType, formattedTime));
        preConfig.setAutoTimestampReady(true);
        if (!preConfig.isRecordOperate()) {
            return;
        }
        String operateColumn = preConfig.getRecordOperateColumnName();
        if (StringUtils.isBlank(operateColumn)) {
            log.warn("记录操作类型已跳过：未配置操作类型字段，将仅更新时间戳");
            return;
        }
        String operateType = jdbcDialect.probeColumnType(conn, jdbcSinkConfig, operateColumn);
        if (operateType == null) {
            log.warn("记录操作类型已跳过：目标表不存在字段 {}，将仅更新时间戳", operateColumn);
            return;
        }
        preConfig.setRecordOperateReady(true);
    }

    private void compareTables(String tableName) throws SQLException {
        int indexOfSubtask = context.getIndexOfSubtask();
        log.info("subtask:{} compare table:{}", indexOfSubtask, tableName);
        List<String> ucColumns = columnMappers.stream().filter(ColumnMapper::isUc).map(ColumnMapper::getSinkColumnName).collect(Collectors.toList());
        String querySource = this.jdbcDialect.getDataSql(this.jdbcSinkConfig, this.columnMappers, this.tmpTable);
        String queryTarget = this.jdbcDialect.getDataSql(this.jdbcSinkConfig, this.columnMappers, tableName);
        try (Connection conn1 = util.getConnection(jdbcSinkConfig); Connection conn2 =
                util.getConnection(jdbcSinkConfig)) {
            try (Statement stmt1 = conn1.createStatement(); Statement stmt2 = conn2.createStatement(); ResultSet rs1 =
                    stmt1.executeQuery(querySource); ResultSet rs2 = stmt2.executeQuery(queryTarget)) {
                ResultSetMetaData md1 = rs1.getMetaData();
                int columnCount = md1.getColumnCount();
                StringBuilder sourceKey = new StringBuilder();
                StringBuilder targetKey = new StringBuilder();
                boolean rs1Done = false;
                boolean rs2Done = false;
                if (rs1.next()) {
                    for (String ucColumn : ucColumns) {
                        String object = util.Object2String(rs1.getObject(ucColumn));
                        sourceKey.append(object);
                    }
                }
                if (rs2.next()) {
                    for (String ucColumn : ucColumns) {
                        String object = util.Object2String(rs2.getObject(ucColumn));
                        targetKey.append(object);
                    }
                }

//            if (sourceKey.length() == 0) {
//                log.info("全部是删除");
//            }
//            if (targetKey.length() == 0) {
//                log.info("全收是新增");
//            }
                if (!sourceKey.toString().isEmpty() && !targetKey.toString().isEmpty()) {
                    int hang = 1;
                    while (true) {
                        int result = sourceKey.toString().compareTo(targetKey.toString());
                        if (result == 0) {
                            if (hang % 10000 == 0) {
                                log.info("已对比" + hang + "行");
                            }
//                        log.info("主键相等");
                            //对比数据
                            boolean change = false;
                            for (int i = 1; i <= columnCount; i++) {
                                Object value1 = rs1.getObject(i);
                                Object value2 = rs2.getObject(i);
                                if (!Util.fieldValueEquals(value1, value2)) {
//                                    log.info("发现字段区别:" + md1.getColumnName(i));
//                                    log.info("新值: " + value1);
//                                    log.info("老值: " + value2);
                                    if (!ignoreColumns.contains(md1.getColumnName(i))) {
                                        String updateSql = jdbcDialect.updateTableSql(jdbcSinkConfig, md1.getColumnName(i), ucColumns);
                                        PreparedStatement preparedStatement = conn.prepareStatement(updateSql);
                                        int paramIndex = 1;
                                        if (jdbcDialect.bindsValueParameter(jdbcSinkConfig, md1.getColumnName(i))) {
                                            preparedStatement.setObject(paramIndex++, rs1.getObject(md1.getColumnName(i)));
                                        }
                                        for (int j = 0; j < ucColumns.size(); j++) {
                                            preparedStatement.setObject(paramIndex++, rs2.getObject(ucColumns.get(j)));
                                        }
                                        preparedStatement.executeUpdate();
                                        preparedStatement.close();
                                        if (!(jdbcDialect instanceof ClickHouseDialect)) {
                                            conn.commit();
                                        }
                                        change = true;
                                    }
                                }
                            }
                            if (change) {
                                midCount.setUpdateCount(midCount.getUpdateCount() + 1);
                            }
                            else {
                                midCount.setKeepCount(midCount.getKeepCount() + 1);
                            }
//                        log.info("同时往下移动");
                            if (rs1.next()) {
                                hang += 1;
                                sourceKey.setLength(0);
                                for (String ucColumn : ucColumns) {
                                    String object = util.Object2String(rs1.getObject(ucColumn));
                                    sourceKey.append(object);
                                }
                            }
                            else {
                                rs1Done = true;
//                            while (rs2.next()) {
//                                log.info("剩下的rs2全部要删除");
//                            }
                                rs2Done = true;
                            }
                            if (rs2.next()) {
                                targetKey.setLength(0);
                                for (String ucColumn : ucColumns) {
                                    String object = util.Object2String(rs2.getObject(ucColumn));
                                    targetKey.append(object);
                                }
                            }
                            else {
                                rs2Done = true;
//                            while (rs1.next()) {
//                                log.info("剩下的rs1全部要插入");
//                            }
                                rs1Done = true;
                            }
                        }
                        if (result > 0) {
//                        log.info("rs2需要往下移,删除rs2");
                            if (rs2.next()) {
                                targetKey.setLength(0);
                                for (String ucColumn : ucColumns) {
                                    String object = util.Object2String(rs2.getObject(ucColumn));
                                    targetKey.append(object);
                                }
                            }
                            else {
                                rs2Done = true;
//                            while (rs1.next()) {
//                                log.info("剩下的rs1全部要插入");
//                            }
                                rs1Done = true;
                            }
                        }
                        if (result < 0) {
//                        log.info("rs1需要往下移,插入rs1");
//                        log.info("sourceKey " + sourceKey);
                            if (rs1.next()) {
                                sourceKey.setLength(0);
                                for (String ucColumn : ucColumns) {
                                    String object = util.Object2String(rs1.getObject(ucColumn));
                                    sourceKey.append(object);
                                }
                            }
                            else {
                                rs1Done = true;
//                            while (rs2.next()) {
//                                log.info("剩下的rs2全部要删除");
//                            }
                                rs2Done = true;
                            }
                        }
                        if (rs1Done && rs2Done) {
                            break;
                        }
                    }
                }
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

    }
}
