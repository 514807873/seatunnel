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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigUtil;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValueFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.env.EnvCommonOptions;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.TypesafeConfigUtils;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.core.starter.exception.TaskExecuteException;
import org.apache.seatunnel.core.starter.execution.PluginExecuteProcessor;
import org.apache.seatunnel.core.starter.execution.RuntimeEnvironment;
import org.apache.seatunnel.core.starter.execution.TaskExecution;
import org.apache.seatunnel.core.starter.flink.FlinkStarter;
import org.apache.seatunnel.translation.flink.metric.FlinkJobMetricsSummary;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.RuntimeExecutionMode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Used to execute a SeaTunnelTask.
 */
public class FlinkExecution implements TaskExecution {

    private static final Logger LOGGER = LoggerFactory.getLogger(FlinkExecution.class);

    private final FlinkRuntimeEnvironment flinkRuntimeEnvironment;
    private final PluginExecuteProcessor<DataStreamTableInfo, FlinkRuntimeEnvironment>
            sourcePluginExecuteProcessor;
    private final PluginExecuteProcessor<DataStreamTableInfo, FlinkRuntimeEnvironment>
            transformPluginExecuteProcessor;
    private final PluginExecuteProcessor<DataStreamTableInfo, FlinkRuntimeEnvironment>
            sinkPluginExecuteProcessor;
    private final List<URL> jarPaths;

    private JobContext jobContext;

    public FlinkExecution(Config config) {
        this.jobContext = new JobContext();
        try {
            jarPaths =
                    new ArrayList<>(
                            Collections.singletonList(
                                    new File(
                                            Common.appStarterDir()
                                                    .resolve(FlinkStarter.APP_JAR_NAME)
                                                    .toString())
                                            .toURI()
                                            .toURL()));
        } catch (MalformedURLException e) {
            throw new SeaTunnelException("load flink starter error.", e);
        }
        Config envConfig = config.getConfig("env");
        registerPlugin(envConfig);
        jobContext.setJobMode(RuntimeEnvironment.getJobMode(config));
        int isRecordErrorData = config.getConfig("env").getInt("isRecordErrorData");
        int maxRecordNumber = config.getConfig("env").getInt("maxRecordNumber");
        jobContext.setIsRecordErrorData(isRecordErrorData);
        jobContext.setMaxRecordNumber(maxRecordNumber);
        this.sourcePluginExecuteProcessor =
                new SourceExecuteProcessor(
                        jarPaths, envConfig, config.getConfigList(Constants.SOURCE), jobContext);
        this.transformPluginExecuteProcessor =
                new TransformExecuteProcessor(
                        jarPaths,
                        envConfig,
                        TypesafeConfigUtils.getConfigList(
                                config, Constants.TRANSFORM, Collections.emptyList()),
                        jobContext);
        this.sinkPluginExecuteProcessor =
                new SinkExecuteProcessor(
                        jarPaths, envConfig, config.getConfigList(Constants.SINK), jobContext);
        appendRuntimeLibJars(config);
        deduplicateJarPaths();

        this.flinkRuntimeEnvironment =
                FlinkRuntimeEnvironment.getInstance(this.registerPlugin(config, jarPaths),jobContext);

        this.sourcePluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
        this.transformPluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
        this.sinkPluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
    }

    public FlinkExecution(Config config, String jobid) {
        this.jobContext = new JobContext();
        try {
            jarPaths =
                    new ArrayList<>(
                            Collections.singletonList(
                                    new File(
                                            Common.appStarterDir()
                                                    .resolve(FlinkStarter.APP_JAR_NAME)
                                                    .toString())
                                            .toURI()
                                            .toURL()));
        } catch (MalformedURLException e) {
            throw new SeaTunnelException("load flink starter error.", e);
        }
        Config envConfig = config.getConfig("env");
        registerPlugin(envConfig);
        jobContext.setJobId(jobid);
        jobContext.setJobMode(RuntimeEnvironment.getJobMode(config));
        int isRecordErrorData = config.getConfig("env").getInt("isRecordErrorData");
        int maxRecordNumber = config.getConfig("env").getInt("maxRecordNumber");
        jobContext.setIsRecordErrorData(isRecordErrorData);
        jobContext.setMaxRecordNumber(maxRecordNumber);
        this.sourcePluginExecuteProcessor =
                new SourceExecuteProcessor(
                        jarPaths, envConfig, config.getConfigList(Constants.SOURCE), jobContext);
        this.transformPluginExecuteProcessor =
                new TransformExecuteProcessor(
                        jarPaths,
                        envConfig,
                        TypesafeConfigUtils.getConfigList(
                                config, Constants.TRANSFORM, Collections.emptyList()),
                        jobContext);
        this.sinkPluginExecuteProcessor =
                new SinkExecuteProcessor(
                        jarPaths, envConfig, config.getConfigList(Constants.SINK), jobContext);
        appendRuntimeLibJars(config);
        deduplicateJarPaths();

        this.flinkRuntimeEnvironment =
                FlinkRuntimeEnvironment.getInstance(this.registerPlugin(config, jarPaths),jobContext);

        this.sourcePluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
        this.transformPluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
        this.sinkPluginExecuteProcessor.setRuntimeEnvironment(flinkRuntimeEnvironment);
    }
    @Override
    public void execute() throws TaskExecuteException {
        List<DataStreamTableInfo> dataStreams = new ArrayList<>();
        dataStreams = sourcePluginExecuteProcessor.execute(dataStreams);
        dataStreams = transformPluginExecuteProcessor.execute(dataStreams);
        sinkPluginExecuteProcessor.execute(dataStreams);
        LOGGER.info(
                "Flink Execution Plan: {}",
                flinkRuntimeEnvironment.getStreamExecutionEnvironment().getExecutionPlan());
        LOGGER.info("Flink job name: {}", flinkRuntimeEnvironment.getJobName());
        if (!flinkRuntimeEnvironment.isStreaming()) {
            flinkRuntimeEnvironment
                    .getStreamExecutionEnvironment()
                    .setRuntimeMode(RuntimeExecutionMode.BATCH);
            LOGGER.info("Flink job Mode: {}", JobMode.BATCH);
        }
        try {
            StreamExecutionEnvironment env = flinkRuntimeEnvironment
                    .getStreamExecutionEnvironment();
            env.registerJobListener(new MyJobListener(this.jobContext.getJobId()));
            env.setRestartStrategy(RestartStrategies.noRestart());
            final long jobStartTime = System.currentTimeMillis();
            JobExecutionResult jobResult =
                    flinkRuntimeEnvironment
                            .getStreamExecutionEnvironment()
                            .execute(flinkRuntimeEnvironment.getJobName());
            final long jobEndTime = System.currentTimeMillis();

            final FlinkJobMetricsSummary jobMetricsSummary =
                    FlinkJobMetricsSummary.builder()
                            .jobExecutionResult(jobResult)
                            .jobStartTime(jobStartTime)
                            .jobEndTime(jobEndTime)
                            .build();

            LOGGER.info("Job finished, execution result: \n{}", jobMetricsSummary);
        } catch (Exception e) {
            throw new TaskExecuteException("Execute Flink job error", e);
        }
    }

    /**
     * Load env.jars / plugins lib / seatunnel lib onto the JM classloader for SPI discovery
     * (e.g. TableTransformFactory in seatunnel-transforms-v2).
     * pipeline.classpaths keeps env.jars, plugins lib, discovered connectors, and filtered
     * runtime lib jars (transform / JDBC drivers). These files already exist on JM/TM
     * local disk, so they must not go through pipeline.jars / Blob.
     * Note: do not use local:// here — Flink 1.15 ConfigUtils.decodeListFromConfig uses
     * java.net.URL and rejects unknown protocol "local".
     */
    private void registerPlugin(Config envConfig) {
        List<Path> thirdPartyJars = new ArrayList<>();
        if (envConfig.hasPath(EnvCommonOptions.JARS.key())) {
            thirdPartyJars =
                    new ArrayList<>(
                            Common.getThirdPartyJars(
                                    envConfig.getString(EnvCommonOptions.JARS.key())));
        }
        thirdPartyJars.addAll(Common.getPluginsJarDependencies());
        List<URL> jarDependencies = pathsToUrls(thirdPartyJars);
        jarDependencies.forEach(
                url ->
                        FlinkAbstractPluginExecuteProcessor.ADD_URL_TO_CLASSLOADER.accept(
                                Thread.currentThread().getContextClassLoader(), url));
        jarPaths.addAll(jarDependencies);

        // Transform SPI and JDBC drivers live under lib; JM must see them on the classloader.
        List<URL> libJars = pathsToUrls(Common.getLibJars());
        libJars.forEach(
                url ->
                        FlinkAbstractPluginExecuteProcessor.ADD_URL_TO_CLASSLOADER.accept(
                                Thread.currentThread().getContextClassLoader(), url));
    }

    /**
     * TM 只带本作业需要的 lib：transform、质量组件、以及 source/sink 实际库类型对应的驱动。
     * 解析不到库类型时回退到旧的宽过滤，避免漏驱动。
     */
    private void appendRuntimeLibJars(Config config) {
        List<URL> libJars = pathsToUrls(Common.getLibJars());
        jarPaths.addAll(selectRuntimeLibJars(config, libJars));
    }

    private void deduplicateJarPaths() {
        Set<String> seen = new LinkedHashSet<>();
        List<URL> unique = new ArrayList<>();
        for (URL jarUrl : jarPaths) {
            if (jarUrl == null) {
                continue;
            }
            if (seen.add(jarUrl.toString())) {
                unique.add(jarUrl);
            }
        }
        jarPaths.clear();
        jarPaths.addAll(unique);
    }

    private List<URL> pathsToUrls(List<Path> paths) {
        return paths.stream()
                .map(Path::toUri)
                .map(
                        uri -> {
                            try {
                                return uri.toURL();
                            } catch (MalformedURLException e) {
                                throw new RuntimeException("the uri of jar illegal:" + uri, e);
                            }
                        })
                .collect(Collectors.toList());
    }

    private List<URL> selectRuntimeLibJars(Config config, List<URL> libJars) {
        Set<String> plugins = new LinkedHashSet<>();
        Set<String> dbHints = new LinkedHashSet<>();
        collectJobHints(config, plugins, dbHints);
        boolean jdbcLike = containsAny(plugins, "jdbc", "xjjdbc", "sqlcdc")
                || plugins.stream().anyMatch(name -> name.contains("cdc"));
        boolean unknownJdbc = jdbcLike && (dbHints.isEmpty() || !canPreciselySelect(dbHints, libJars));
        List<URL> runtimeJars = new ArrayList<>();
        for (URL jarUrl : libJars) {
            String name = new File(jarUrl.getFile()).getName().toLowerCase();
            if (keepRuntimeLibJar(name, dbHints, jdbcLike, unknownJdbc)) {
                runtimeJars.add(jarUrl);
            }
        }
        LOGGER.info(
                "Runtime lib jars for TM: plugins={}, dbHintCount={}, fallback={}, selected={}/{}",
                plugins,
                dbHints.size(),
                unknownJdbc,
                runtimeJars.size(),
                libJars.size());
        return runtimeJars;
    }

    private void collectJobHints(Config config, Set<String> plugins, Set<String> dbHints) {
        for (String section : Arrays.asList(Constants.SOURCE, Constants.TRANSFORM, Constants.SINK)) {
            if (!config.hasPath(section)) {
                continue;
            }
            for (Config plugin : config.getConfigList(section)) {
                if (plugin.hasPath("plugin_name")) {
                    plugins.add(plugin.getString("plugin_name").toLowerCase());
                }
                for (String key :
                        Arrays.asList(
                                "db_type",
                                "dbType",
                                "driver",
                                "url",
                                "dialect",
                                "base-url",
                                "base_url")) {
                    if (!plugin.hasPath(key)) {
                        continue;
                    }
                    String value = plugin.getString(key);
                    if (value == null || value.isEmpty()) {
                        continue;
                    }
                    String lower = value.toLowerCase();
                    if (("url".equals(key) || "base-url".equals(key) || "base_url".equals(key))
                            && !lower.startsWith("jdbc:")) {
                        continue;
                    }
                    dbHints.add(lower);
                }
            }
        }
    }

    private boolean keepRuntimeLibJar(
            String jarName, Set<String> dbHints, boolean jdbcLike, boolean unknownJdbc) {
        if (jarName.contains("transform") || jarName.contains("quality-checker")) {
            return true;
        }
        // ClickHouse / CDC 等驱动依赖 netty，漏带会直接起不来。
        if (jarName.contains("netty-")) {
            return true;
        }
        if (!jdbcLike) {
            return false;
        }
        // XJJDBC/JDBC 会回写盘古 MySQL，驱动必须在。
        if (jarName.contains("mysql-connector")) {
            return true;
        }
        if (unknownJdbc) {
            return isLegacyRuntimeLibJar(jarName);
        }
        return matchesDbHint(jarName, dbHints);
    }

    private boolean matchesDbHint(String jarName, Set<String> dbHints) {
        for (String hint : dbHints) {
            if (containsHint(hint, "oracle")
                    && (jarName.contains("ojdbc")
                            || jarName.contains("orai18n")
                            || jarName.startsWith("xdb"))) {
                return true;
            }
            if (containsHint(hint, "mysql", "doris") && jarName.contains("mysql-connector")) {
                return true;
            }
            if (containsHint(hint, "mariadb") && jarName.contains("mariadb")) {
                return true;
            }
            if (containsHint(hint, "clickhouse") && jarName.contains("clickhouse")) {
                return true;
            }
            if (containsHint(hint, "sqlserver", "mssql") && jarName.contains("mssql")) {
                return true;
            }
            if (containsHint(hint, "pgsql", "postgres", "vastbase", "gauss")
                    && jarName.contains("postgresql")) {
                return true;
            }
            if (containsHint(hint, "dameng", "dmjdbc") && jarName.contains("dmjdbc")) {
                return true;
            }
            if (containsHint(hint, "hexadb") && jarName.contains("hexadb")) {
                return true;
            }
            if (containsHint(hint, "trino") && jarName.contains("trino")) {
                return true;
            }
            if (containsHint(hint, "db2") && jarName.contains("db2")) {
                return true;
            }
            if (containsHint(hint, "redshift") && jarName.contains("redshift")) {
                return true;
            }
            if (containsHint(hint, "sqlite") && jarName.contains("sqlite")) {
                return true;
            }
            if (containsHint(hint, "tablestore") && jarName.contains("tablestore")) {
                return true;
            }
            if (containsHint(hint, "tera") && jarName.contains("terajdbc")) {
                return true;
            }
            if (containsHint(hint, "highgo") && jarName.contains("highgo")) {
                return true;
            }
            if (containsHint(hint, "king_base", "kingbase") && jarName.contains("kingbase")) {
                return true;
            }
            if (containsHint(hint, "polardb") && jarName.contains("polardb")) {
                return true;
            }
            if (containsHint(hint, "oscar") && jarName.contains("oscar")) {
                return true;
            }
        }
        return false;
    }

    private boolean isKnownDbHint(String hint) {
        return containsHint(
                hint,
                "oracle",
                "mysql",
                "doris",
                "mariadb",
                "clickhouse",
                "sqlserver",
                "mssql",
                "pgsql",
                "postgres",
                "vastbase",
                "gauss",
                "dameng",
                "dmjdbc",
                "hexadb",
                "trino",
                "db2",
                "redshift",
                "sqlite",
                "tablestore",
                "tera",
                "highgo",
                "king_base",
                "kingbase",
                "polardb",
                "oscar");
    }

    private boolean hasMatchingLibJar(String hint, List<URL> libJars) {
        for (URL jarUrl : libJars) {
            String name = new File(jarUrl.getFile()).getName().toLowerCase();
            if (matchesDbHint(name, Collections.singleton(hint))) {
                return true;
            }
        }
        return false;
    }

    private boolean containsHint(String hint, String... tokens) {
        for (String token : tokens) {
            if (hint.contains(token)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 每个库提示都能识别，且镜像 lib 里确实有对应驱动时，才走精确过滤。
     * HIGHGO/KING_BASE 等驱动当前不在 lib 中，回退旧宽过滤，保持与现网一致。
     */
    private boolean canPreciselySelect(Set<String> dbHints, List<URL> libJars) {
        for (String hint : dbHints) {
            if (!isKnownDbHint(hint)) {
                return false;
            }
            if (containsHint(hint, "mysql", "doris") && !containsHint(hint, "mariadb")) {
                continue;
            }
            if (!hasMatchingLibJar(hint, libJars)) {
                return false;
            }
        }
        return true;
    }

    private boolean containsAny(Set<String> values, String... tokens) {
        for (String value : values) {
            for (String token : tokens) {
                if (value.contains(token)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** 旧宽过滤，仅在 JDBC 作业解析不到库类型时兜底。 */
    private boolean isLegacyRuntimeLibJar(String jarName) {
        return jarName.contains("transform")
                || jarName.contains("jdbc")
                || jarName.contains("mysql-connector")
                || jarName.contains("postgresql")
                || jarName.contains("clickhouse")
                || jarName.contains("ojdbc")
                || jarName.contains("orai18n")
                || jarName.contains("dmjdbc")
                || jarName.contains("mssql")
                || jarName.contains("db2jcc")
                || jarName.contains("hexadb")
                || jarName.contains("trino")
                || jarName.contains("redshift")
                || jarName.contains("sqlite")
                || jarName.contains("tablestore")
                || jarName.contains("terajdbc")
                || jarName.startsWith("xdb")
                || jarName.contains("quality-checker")
                || jarName.contains("netty-");
    }

    private Config registerPlugin(Config config, List<URL> jars) {
        // JM/TM 同镜像，本地 jar 只挂 classpaths，避免再走 Blob 分发。
        return this.injectJarsToConfig(
                config, ConfigUtil.joinPath("env", "pipeline", "classpaths"), jars);
    }

    private Config injectJarsToConfig(Config config, String path, List<URL> jars) {
        List<URL> validJars = new ArrayList<>();
        for (URL jarUrl : jars) {
            if (jarUrl != null && new File(jarUrl.getFile()).exists()) {
                validJars.add(jarUrl);
                LOGGER.info("Inject jar to config: {}", jarUrl);
            } else {
                LOGGER.warn("Remove invalid jar when inject jars into config: {}", jarUrl);
            }
        }

        Set<String> pipelineJars = new LinkedHashSet<>();
        if (config.hasPath(path)) {
            Arrays.stream(config.getString(path).split(";"))
                    .filter(uri -> uri != null && !uri.isEmpty())
                    // Skip local:// leftovers; Flink 1.15 cannot decode them via java.net.URL.
                    .filter(uri -> !uri.regionMatches(true, 0, "local:", 0, 6))
                    .forEach(pipelineJars::add);
        }
        for (URL jarUrl : validJars) {
            pipelineJars.add(jarUrl.toString());
        }

        return config.withValue(
                path, ConfigValueFactory.fromAnyRef(String.join(";", pipelineJars)));
    }
}
