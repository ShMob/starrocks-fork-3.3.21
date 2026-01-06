// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.qe;

import com.google.common.collect.ImmutableSet;
import com.starrocks.analysis.SlotId;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.TabletInvertedIndex;
import com.starrocks.common.Config;
import com.starrocks.common.InternalErrorCode;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.profile.Tracers;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.connector.ConnectorMetadata;
import com.starrocks.connector.exception.GlobalDictNotMatchException;
import com.starrocks.connector.exception.RemoteFileNotFoundException;
import com.starrocks.connector.statistics.ConnectorTableColumnKey;
import com.starrocks.planner.HdfsScanNode;
import com.starrocks.planner.ScanNode;
import com.starrocks.rpc.RpcException;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.AdminSetReplicaStatusStmt;
import com.starrocks.sql.ast.CreateTableAsSelectStmt;
import com.starrocks.sql.ast.CreateTableLikeStmt;
import com.starrocks.sql.ast.CreateTableStmt;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.optimizer.statistics.IRelaxDictManager;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TStatusCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class ExecuteExceptionHandler {

    private static final Logger LOG = LogManager.getLogger(ExecuteExceptionHandler.class);

    private static final Set<String> SCHEMA_NOT_MATCH_ERROR = ImmutableSet.of("invalid field name");

    public static void handle(Exception e, RetryContext context) throws Exception {
        if (e instanceof RemoteFileNotFoundException) {
            handleRemoteFileNotFound((RemoteFileNotFoundException) e, context);
        } else if (e instanceof RpcException) {
            handleRpcException((RpcException) e, context);
        } else if (e instanceof StarRocksException) {
            handleUserException((StarRocksException) e, context);
        } else if (e instanceof GlobalDictNotMatchException) {
            handleGlobalDictNotMatchException((GlobalDictNotMatchException) e, context);
        } else {
            throw e;
        }
    }

    public static boolean isRetryableStatus(TStatusCode statusCode) {
        return statusCode == TStatusCode.REMOTE_FILE_NOT_FOUND
                || statusCode == TStatusCode.THRIFT_RPC_ERROR
                || statusCode == TStatusCode.GLOBAL_DICT_NOT_MATCH;
    }

    // If modifications are made to the partition files of a Hive table by user,
    // such as through "insert overwrite partition", the Frontend couldn't be aware of these changes.
    // As a result, queries may use the file information cached in the FE for execution.
    // When the Backend cannot find the corresponding files, it returns a "Status::ACCESS_REMOTE_FILE_ERROR."
    // To handle this exception, we perform a retry. Before initiating the retry, we need to
    // refresh the metadata cache for the table and clear the query-level metadata cache.
    private static void handleRemoteFileNotFound(RemoteFileNotFoundException e, RetryContext context) {
        List<ScanNode> scanNodes = context.execPlan.getScanNodes();
        boolean existExternalCatalog = false;
        for (ScanNode scanNode : scanNodes) {
            if (scanNode instanceof HdfsScanNode) {
                HiveTable hiveTable = ((HdfsScanNode) scanNode).getHiveTable();
                String catalogName = hiveTable.getCatalogName();
                if (CatalogMgr.isExternalCatalog(catalogName)) {
                    existExternalCatalog = true;
                    ConnectorMetadata metadata = GlobalStateMgr.getCurrentState().getMetadataMgr()
                            .getOptionalMetadata(hiveTable.getCatalogName()).get();
                    // refresh catalog level metadata cache
                    metadata.refreshTable(hiveTable.getCatalogDBName(), hiveTable, new ArrayList<>(), true);
                    // clear query level metadata cache
                    metadata.clear();
                }
            }
        }
        if (!existExternalCatalog) {
            throw e;
        }
        Tracers.record(Tracers.Module.EXTERNAL, "HMS.RETRY", String.valueOf(context.retryTime + 1));
    }

    private static void tryTriggerRefreshDictAsync(GlobalDictNotMatchException e, RetryContext context) {
        Pair<Optional<Integer>, Optional<String>> err = e.extract();
        if (err.first.isEmpty()) {
            return;
        }
        SlotId slotId = new SlotId(err.first.get());
        for (ScanNode scanNode : context.execPlan.getScanNodes()) {
            if (scanNode.getDesc().getSlots().stream().anyMatch(x -> x.getId().equals(slotId))) {
                String columnName = scanNode.getDesc().getSlot(slotId.asInt()).getColumn().getName();
                String tableUUID = scanNode.getDesc().getTable().getUUID();
                IRelaxDictManager.getInstance().invalidTemporarily(tableUUID, columnName);
                GlobalStateMgr.getCurrentState().getConnectorTableTriggerAnalyzeMgr().
                        addDictUpdateTask(new ConnectorTableColumnKey(tableUUID, columnName), err.second);
                return;
            }
        }
    }

    private static void handleGlobalDictNotMatchException(GlobalDictNotMatchException e, RetryContext context)
            throws Exception {
        // trigger async collect dict
        tryTriggerRefreshDictAsync(e, context);

        // rerun without low cardinality optimization
        ConnectContext connectContext = context.connectContext;
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeOnLake(false);
        rebuildExecPlan(e, context);
        connectContext.getSessionVariable().setUseLowCardinalityOptimizeOnLake(true);
    }

    private static void handleRpcException(RpcException e, RetryContext context) throws Exception {
        // When enable_collect_query_detail_info is set to true, the plan will be recorded in the query detail,
        // and hence there is no need to log it here.
        ConnectContext connectContext = context.connectContext;
        if (context.retryTime == 0 && connectContext.getQueryDetail() == null &&
                Config.log_plan_cancelled_by_crash_be) {
            LOG.warn(
                    "Query cancelled by crash of backends or RpcException, [QueryId={}] [SQL={}] [Plan={}]",
                    DebugUtil.printId(connectContext.getExecutionId()),
                    context.parsedStmt.getOrigStmt() == null ? "" : context.parsedStmt.getOrigStmt().originStmt,
                    context.execPlan == null ? "" : context.execPlan.getExplainString(TExplainLevel.COSTS),
                    e);
        }
        // rebuild the exec plan in case the node is not available any more.
        rebuildExecPlan(e, context);
    }

    private static void rebuildExecPlan(Exception e, RetryContext context) throws Exception {
        try {
            context.execPlan = StatementPlanner.plan(context.parsedStmt, context.connectContext);
        } catch (Exception e1) {
            // encounter exception when re-plan, just log the new error but throw the original cause.
            if (LOG.isDebugEnabled()) {
                ConnectContext connectContext = context.connectContext;
                LOG.debug("encounter exception when retry, [QueryId={}] [SQL={}], ",
                        DebugUtil.printId(connectContext.getExecutionId()),
                        context.parsedStmt.getOrigStmt() == null ? "" :
                                context.parsedStmt.getOrigStmt().originStmt,
                        e1);
            }
            // MOHAYMEN START
            com.starrocks.qe.ExecuteExceptionHandler.handle(e1, context);
            // MOHAYMEN END
            throw e;
        }
    }

    // MOHAYMEN START
    // private static void handleUserException(StarRocksException e, RetryContext context) throws Exception {
    //     String msg = e.getMessage();
    //     if (context.parsedStmt instanceof QueryStatement) {
    //         for (String errMsg : SCHEMA_NOT_MATCH_ERROR) {
    //             if (msg.contains(errMsg)) {
    //                 rebuildExecPlan(e, context);
    //                 return;
    //             }
    //         }
    //         // if it is cancelled due to backend not alive, rebuild the plan and retry again
    //         if (e.getInternalErrorCode().equals(InternalErrorCode.CANCEL_NODE_NOT_ALIVE_ERR)) {
    //             rebuildExecPlan(e, context);
    //             return;
    //         }
    //     }
    //     throw e;
    // }




    private static class TabletInfo {
        public final long tabletId;
        public final long backendId;

        public TabletInfo(long tabletId, long backendId) {
            this.tabletId = tabletId;
            this.backendId = backendId;
        }
    }

    private static com.starrocks.qe.ExecuteExceptionHandler.TabletInfo extractTabletIdAndBEIdFromErr(String msg) {
        long tabletId = -1;
        long backendId = -1;
        try {
            if (msg.contains("no delete vector found") || msg.contains("Load rowset failed") 
                        || msg.contains("Load segment failed")) {
                Pattern pattern = Pattern.compile("tablet:(\\d+)");
                Matcher matcher = pattern.matcher(msg);

                Pattern bePattern = Pattern.compile("BE:(\\d+)");
                Matcher beMatcher = bePattern.matcher(msg);

                if (matcher.find()) {
                    tabletId = Long.parseLong(matcher.group(1));
                }
                if (beMatcher.find()) {
                    backendId = Long.parseLong(beMatcher.group(1));
                }
            } else if (msg.contains("tablet does not exist")) {
                Pattern pattern = Pattern.compile("tablet_id=(\\d+)");
                Matcher matcher = pattern.matcher(msg);

                Pattern bePattern = Pattern.compile("\\[id=(\\d+)");
                Matcher beMatcher = bePattern.matcher(msg);

                if (matcher.find()) {
                    tabletId = Long.parseLong(matcher.group(1));
                }
                if (beMatcher.find()) {
                    backendId = Long.parseLong(beMatcher.group(1));
                }
            } else if (msg.contains("PTabletWriterAddSegmentRequest tablet_id")) {
                Pattern pattern = Pattern.compile("tablet_id (\\d+)");
                Matcher matcher = pattern.matcher(msg);

                Pattern bePattern = Pattern.compile("\\[ID: (\\d+)]");
                Matcher beMatcher = bePattern.matcher(msg);

                if (matcher.find()) {
                    tabletId = Long.parseLong(matcher.group(1));
                }
                if (beMatcher.find()) {
                    backendId = Long.parseLong(beMatcher.group(1));
                }
            } else {
                Pattern pattern = Pattern.compile("(/opt.*?\\.dat)");
                Matcher matcher = pattern.matcher(msg);
                if (matcher.find()) {
                    String path = matcher.group(1);
                    String[] parts = path.split("/");
                    if (parts.length > 6) {
                        tabletId = Long.parseLong(parts[7]); // 0-based index
                    }
                }
                // 2️⃣ Extract number after BE:
                Pattern bePattern = Pattern.compile("BE:(\\d+)");
                Matcher beMatcher = bePattern.matcher(msg);
                if (beMatcher.find()) {
                    backendId = Long.parseLong(beMatcher.group(1));
                }
            }

        } catch (Exception excp) {
            LOG.warn("MHMNLOG - Couldn't find the tablet or backend id, " +
                            "continuing with tablet and backend excpetion: {}", excp);
        }
        return new com.starrocks.qe.ExecuteExceptionHandler.TabletInfo(tabletId, backendId);

    }

    // Set replica status to bad
    private static void markReplicaAsBad(com.starrocks.qe.ExecuteExceptionHandler.TabletInfo tabletInfo,
                                         ConnectContext context) {
        try {
            StatementBase statementBase;
            String originStmt = String.format(
                    "admin set replica status" +
                            " properties(\"tablet_id\" =" +
                            " \"%s\",\"backend_id\" = \"%s\",\"status\" = \"bad\");",
                    String.valueOf(tabletInfo.tabletId), String.valueOf(tabletInfo.backendId)
            );
            LOG.info("MHMNLOG - Running statement in executeExceptionHandler: {}",
                    originStmt);
            statementBase =
                    com.starrocks.sql.parser.SqlParser.parse(originStmt,
                            context.getSessionVariable()).get(0);
            com.starrocks.sql.analyzer.Analyzer.analyze(statementBase, context);
            AdminSetReplicaStatusStmt stmt = (AdminSetReplicaStatusStmt) statementBase;
            GlobalStateMgr.getCurrentState().getLocalMetastore().setReplicaStatus(stmt);
            LOG.info("MHMNLOG - In markReplicaAsBad, Marked tablet {} on backend {}" +
                            " as bad due to bad page error by running statement",
                    tabletInfo.tabletId, tabletInfo.backendId);
            Thread.sleep(1000);
        } catch (Exception excp) {
            LOG.warn("MHMNLOG - In markReplicaAsBad, " +
                    "Failed to set replica to bad: {}", excp);
        }
    }

    // verify that the replica status actually changed before logging success
    private static boolean isReplicaBad(com.starrocks.qe.ExecuteExceptionHandler.TabletInfo tabletInfo) {
        boolean markedBad = false;
        try {
            TabletInvertedIndex invertedIndex = GlobalStateMgr.getCurrentState().getTabletInvertedIndex();
            Replica replica = invertedIndex.getReplica(tabletInfo.tabletId, tabletInfo.backendId);
            if (replica != null) {
                // Replica#getState() returns an enum; compare to BAD
                // (use Replica.ReplicaState to reference the enum defined in Replica)
                if (replica.isBad()) {
                    markedBad = true;
                }
            }
            if (markedBad) {
                LOG.info("MHMNLOG - After first SetReplicaAsBad Tablet {} " +
                                "on backend {} is set to bad.",
                        tabletInfo.tabletId, tabletInfo.backendId);
            } else {
                LOG.warn("MHMNLOG - After first SetReplicaAsBad Tablet {} " +
                                "on backend {} is not set to bad.",
                        tabletInfo.tabletId, tabletInfo.backendId);
            }
        } catch (Exception excp) {
            LOG.warn("MHMNLOG - In isReplicaBad, Failed with exception" +
                    ": {}", excp);
        }
        return markedBad;
    }

    private static boolean isCorruptedTabletErr(String msg) {
        return msg.contains("Bad page")
                || msg.contains("invalid pos")
                || msg.contains("num of element information corrupted")
                || msg.contains("invalid size_of_elem")
                || msg.contains("invalid data size")
                || msg.contains("Size information unmatched")
                || msg.contains("no delete vector found")
                || msg.contains("invalid size info")
                || msg.contains("can not read fully")
                || msg.contains("Load rowset failed")
                || msg.contains("Load segment failed")
                || msg.contains("tablet does not exist")
                || msg.contains("invalid encoding")
                || msg.contains("PTabletWriterAddSegmentRequest tablet_id");
    }

    public static boolean isSupportedQueryErr(String msg) {
        return msg.contains("invalid encoding")
                || msg.contains("is not exists")
                || msg.contains("files are not sorted properly");
    }

    public static boolean isSupportedFatalErr(String msg) {
        return msg.contains("crash of backends")
                || msg.contains("Host is down")
                || msg.contains("Backend node not found");
    }

    public static boolean isSupportedLoadErr(String msg) {
        return msg.contains("no associated load channel")
                || msg.contains("clear_meta inprogress")
                || msg.contains("fail to add visible rowset to tablet")
                || msg.contains("publish_version has error.")
                || msg.contains("Txn are correpsonds to two different rowsets.");
    }

    // Check for bad page errors and if the msg is a bad page/corrupted tablet err set replica to bad, rebuild plan and return true, if not then return false
    private static boolean handleCorruptedTabletExceptionsAndRebuildExecPlan(UserException e,
                  com.starrocks.qe.ExecuteExceptionHandler.RetryContext context) throws Exception {
        LOG.warn("MHMNLOG - Entered handleCorruptedTabletExceptionsAndRebuildExecPlan");
        String msg = e.getMessage();
        if (checkAndRepairCorruptedReplicaExceptions(msg, context.connectContext)
                || isSupportedQueryErr(msg) || isSupportedFatalErr(msg)) {
            LOG.warn("MHMNLOG - In handleCorruptedTabletExceptionsAndRebuildExecPlan: " +
                    "rebuilding plan");
            rebuildExecPlan(e, context);
            return true;
        }
        LOG.warn("MHMNLOG - In handleCorruptedTabletExceptionsAndRebuildExecPlan, " +
                "returning false");
        return false;
    }

    // Check for bad page errors and if the msg is a bad page/corrupted tablet err set replica to bad, rebuild plan and return true, if not then return false
    public static boolean checkAndRepairCorruptedReplicaExceptions(String msg,
                                                                   ConnectContext context) throws Exception {
        LOG.warn("MHMNLOG - Entered checkAndRepairCorruptedReplicaExceptions");
        // String msg = e.getMessage();
        if (isCorruptedTabletErr(msg)) {
            // Parse tablet_id and backend_id from the message
            com.starrocks.qe.ExecuteExceptionHandler.TabletInfo tabletInfo = extractTabletIdAndBEIdFromErr(msg);
            try {
                if (tabletInfo.tabletId != -1 && tabletInfo.backendId != -1) {
                    markReplicaAsBad(tabletInfo, context);
                    isReplicaBad(tabletInfo);
                }
            } catch (Exception parseEx) {
                LOG.warn("MHMNLOG - Failed to parse tablet_id and " +
                                "backend_id from bad page message: {}",
                        msg, parseEx);
            }
            return true;
        }
        LOG.warn("MHMNLOG - In checkAndRepairCorruptedReplicaExceptions, " +
                "returning false");
        return false;
    }


    // TODO: This is where use exception handles.
    private static void handleUserException(StarRocksException e, RetryContext context) throws Exception {
        String msg = e.getMessage();
        if (context.parsedStmt instanceof QueryStatement || context.parsedStmt instanceof CreateTableStmt ||
            context.parsedStmt instanceof CreateTableAsSelectStmt ||
            context.parsedStmt instanceof CreateTableLikeStmt) {
            for (String errMsg : SCHEMA_NOT_MATCH_ERROR) {
                if (msg.contains(errMsg)) {
                    rebuildExecPlan(e, context);
                    return;
                }
            }
            // if it is cancelled due to backend not alive, rebuild the plan and retry again
            if (e.getInternalErrorCode().equals(InternalErrorCode.CANCEL_NODE_NOT_ALIVE_ERR)) {
                rebuildExecPlan(e, context);
                return;
            }
            if (handleCorruptedTabletExceptionsAndRebuildExecPlan(e, context)) {
                return;
            }
        }
        throw e;
    }

    public static class RetryContext {
        private int retryTime;

        private ExecPlan execPlan;

        private ConnectContext connectContext;

        private StatementBase parsedStmt;

        public RetryContext(int retryTime, ExecPlan execPlan, ConnectContext connectContext,
                            StatementBase parsedStmt) {
            this.retryTime = retryTime;
            this.execPlan = execPlan;
            this.connectContext = connectContext;
            this.parsedStmt = parsedStmt;
        }

        public ExecPlan getExecPlan() {
            return execPlan;
        }

        public void setRetryTime(int retryTime) {
            this.retryTime = retryTime;
        }
    }
}
