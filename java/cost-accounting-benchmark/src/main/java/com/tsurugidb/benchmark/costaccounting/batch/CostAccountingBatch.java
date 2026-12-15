/*
 * Copyright 2023-2026 Project Tsurugi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.tsurugidb.benchmark.costaccounting.batch;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.tsurugidb.benchmark.costaccounting.batch.task.BenchBatchFactoryTask;
import com.tsurugidb.benchmark.costaccounting.batch.task.BenchBatchItemTask;
import com.tsurugidb.benchmark.costaccounting.batch.task.BenchBatchTxOption;
import com.tsurugidb.benchmark.costaccounting.db.CostBenchDbManager;
import com.tsurugidb.benchmark.costaccounting.db.CostBenchDbManager.DbManagerPurpose;
import com.tsurugidb.benchmark.costaccounting.db.DbmsType;
import com.tsurugidb.benchmark.costaccounting.db.dao.CostMasterDao;
import com.tsurugidb.benchmark.costaccounting.db.dao.FactoryMasterDao;
import com.tsurugidb.benchmark.costaccounting.db.dao.ItemConstructionMasterDao;
import com.tsurugidb.benchmark.costaccounting.db.dao.ItemManufacturingMasterDao;
import com.tsurugidb.benchmark.costaccounting.db.dao.ItemMasterDao;
import com.tsurugidb.benchmark.costaccounting.db.dao.MeasurementMasterDao;
import com.tsurugidb.benchmark.costaccounting.db.dao.ResultTableDao;
import com.tsurugidb.benchmark.costaccounting.db.entity.ItemManufacturingMaster;
import com.tsurugidb.benchmark.costaccounting.init.InitialData;
import com.tsurugidb.benchmark.costaccounting.util.BenchConst;
import com.tsurugidb.benchmark.costaccounting.util.BenchConst.BatchFactoryOrder;
import com.tsurugidb.benchmark.costaccounting.util.BenchConst.IsolationLevel;
import com.tsurugidb.benchmark.costaccounting.util.BenchRandom;
import com.tsurugidb.benchmark.costaccounting.util.ThreadUtil;
import com.tsurugidb.iceaxe.transaction.manager.TgTmSetting;
import com.tsurugidb.iceaxe.transaction.option.TgTxOption;
import com.tsurugidb.iceaxe.transaction.option.TgTxOptionLtx;

public class CostAccountingBatch {
    private static final Logger LOG = LoggerFactory.getLogger(CostAccountingBatch.class);

    public static final TgTxOptionLtx BATCH_LTX_OPTION;
    static {
        if (BenchConst.useReadArea()) {
            BATCH_LTX_OPTION = TgTxOption.ofLTX(BenchConst.DEFAULT_TX_OPTION).addWritePreserve(ResultTableDao.TABLE_NAME) //
                    .addInclusiveReadArea(ItemManufacturingMasterDao.TABLE_NAME, ItemConstructionMasterDao.TABLE_NAME, ItemMasterDao.TABLE_NAME, CostMasterDao.TABLE_NAME,
                            MeasurementMasterDao.TABLE_NAME);
        } else {
            BATCH_LTX_OPTION = TgTxOption.ofLTX(ResultTableDao.TABLE_NAME);
        }
    }
    private static final TgTmSetting TX_BATCH = TgTmSetting.of(BATCH_LTX_OPTION);

    public static void main(String... args) {
        int exitCode = main0(args);
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    public static int main0(String... args) {
        LocalDate batchDate = InitialData.DEFAULT_BATCH_DATE;
        if (args.length > 0) {
            batchDate = LocalDate.parse(args[0]);
        }

        List<Integer> factoryList = null;
        if (args.length > 1) {
            factoryList = StringUtil.toIntegerList(args[1]);
        }

        int commitRatio = 100;
        if (args.length > 2) {
            commitRatio = Integer.parseInt(args[2].trim());
        }

        String executeType = BenchConst.batchExecuteType();
        var config = new BatchConfig(DbManagerPurpose.BATCH, executeType, batchDate, factoryList, commitRatio);
        config.setIsolationLevel(BenchConst.batchJdbcIsolationLevel());
        config.setTxOptions(BenchConst.batchTsurugiTxOption());
        config.setBatchFactoryOrder(BenchConst.getBatchFactoryOrder());
        config.setThreadSize(BenchConst.batchThreadSize());
        initializeConfig(config);

        try {
            return new CostAccountingBatch().main(config);
        } finally {
            LOG.info("Counter infos: \n---\n{}---", CostBenchDbManager.createCounterReport());
        }
    }

    public static void initializeConfig(BatchConfig config) {
        var initConfig = new BatchConfig(DbManagerPurpose.BATCH_INIT, config.getExecuteType(), config.getBatchDate(), List.of(), 100);
        initConfig.setIsolationLevel((BenchConst.dbmsType() == DbmsType.TSURUGI) ? IsolationLevel.SERIALIZABLE : IsolationLevel.READ_COMMITTED);
        try (CostBenchDbManager manager = createDbManager(initConfig)) {
            List<Integer> factoryList = config.getFactoryList();
            if (factoryList == null || factoryList.isEmpty()) {
                factoryList = getAllFactory(manager);
                config.setFactoryList(factoryList);
            }

            if (config.getBatchFactoryOrder() != BatchFactoryOrder.NONE) {
                var countMap = getFactoryCount(manager, config.getBatchDate());
                config.setFactoryCount(countMap);
            }
        }
        CostBenchDbManager.initCounter();
    }

    private static List<Integer> getAllFactory(CostBenchDbManager manager) {
        FactoryMasterDao dao = manager.getFactoryMasterDao();

        var setting = TgTmSetting.ofAlways(TgTxOption.ofRTX().label("select all factory"));
        return manager.execute(setting, dao::selectAllId);
    }

    private static Map<Integer, Integer> getFactoryCount(CostBenchDbManager manager, LocalDate date) {
        ItemManufacturingMasterDao dao = manager.getItemManufacturingMasterDao();

        var setting = TgTmSetting.ofAlways(TgTxOption.ofRTX().label("select count from item_manufacturing_master"));
        var list = manager.execute(setting, () -> dao.selectCount(date));
        return list.stream().collect(Collectors.toMap(c -> c.getImFId(), c -> c.getCount()));
    }

    private BatchConfig config;
    private CostBenchDbManager dbManager;
    private final AtomicInteger tryCounter = new AtomicInteger(0);
    private final AtomicInteger abortCounter = new AtomicInteger(0);
    private int itemCount;
    private final AtomicInteger commitCount = new AtomicInteger(0);
    private final AtomicInteger rollbackCount = new AtomicInteger(0);

    public CostAccountingBatch() {
    }

    public int main(BatchConfig config) {
        this.config = config;
        logStart();

        int exitCode;
        try (CostBenchDbManager manager = createDbManager(config)) {
            this.dbManager = manager;

            LOG.info("batchDate={}", config.getBatchDate());
            LOG.info("factory={}", StringUtil.toString(config.getFactoryList()));
            LOG.info("commitRatio={}", config.getCommitRatio());
            if (!dbManager.isTsurugi()) {
                LOG.info("isolation={}", config.getIsolationLevel());
            }

            String type = config.getExecuteType();
            LOG.info("batch.execute.type={}", type);
            switch (type) {
            case BenchConst.SEQUENTIAL_SINGLE_TX:
                exitCode = executeSequentialSingleTx();
                break;
            case BenchConst.SEQUENTIAL_FACTORY_TX:
                exitCode = executeSequentialFactoryTx();
                break;
            case BenchConst.PARALLEL_SINGLE_TX:
                exitCode = executeParallelSingleTx();
                break;
            case BenchConst.PARALLEL_FACTORY_TX:
            case BenchConst.PARALLEL_FACTORY_SESSION:
                exitCode = executeParallelFactoryTx();
                break;
            case "stream":
                exitCode = executeStream();
                break;
            case "queue":
                exitCode = executeQueue();
                break;
            case "debug":
                exitCode = executeForDebug1();
                break;
            default:
                throw new UnsupportedOperationException(type);
            }
        }

        logEnd();
        return exitCode;
    }

    private static CostBenchDbManager createDbManager(BatchConfig config) {
        var type = BenchConst.batchDbManagerType();
        var purpose = config.getDbManagerPurpose();
        boolean isMultiSession = config.getExecuteType().equals(BenchConst.PARALLEL_FACTORY_SESSION);
        return CostBenchDbManager.createInstance(type, purpose, config.getIsolationLevel(), isMultiSession);
    }

    private LocalDateTime startTime;

    protected void logStart() {
        startTime = LocalDateTime.now();
        LOG.info("start {}", startTime);
    }

    protected void logEnd() {
        LOG.info("commit={}, rollback={}", commitCount.get(), rollbackCount.get());
        LocalDateTime endTime = LocalDateTime.now();
        LOG.info("end {}[ms]", startTime.until(endTime, ChronoUnit.MILLIS));
    }

    private int executeSequentialSingleTx() {
        var batchDate = config.getBatchDate();
        var factoryList = config.getSortedFactoryList();

        BenchBatchItemTask itemTask = newBenchBatchItemTask(batchDate);

        var option = BenchBatchTxOption.of(config);
        LOG.info("tx={}", option);
        TgTmSetting setting = TgTmSetting.of(option);

        AtomicInteger tryInThisTx = new AtomicInteger(0);
        dbManager.execute(setting, () -> {
            tryInThisTx.incrementAndGet();
            tryCounter.incrementAndGet();

            int count = 0;
            for (int factoryId : factoryList) {
                BenchBatchFactoryTask thread = newBenchBatchFactoryThread(batchDate, factoryId);

                int c = thread.runInTransaction(itemTask);
                LOG.info("processed ({}, {}), count={}", batchDate, factoryId, c);
                count += c;
            }

            commitOrRollback(batchDate, count);
            this.itemCount = count;
        });
        abortCounter.addAndGet(tryInThisTx.get() - 1);
        return 0;
    }

    private void commitOrRollback(LocalDate batchDate, int count) {
        int commitRatio = config.getCommitRatio();

        var random = new BenchRandom();
        int n = random.random(0, 99);
        if (n < commitRatio) {
            dbManager.commit(() -> {
                commitCount.addAndGet(count);
                LOG.info("commit ({}), count={}", batchDate, count);
            });
        } else {
            dbManager.rollback(() -> {
                rollbackCount.addAndGet(count);
                LOG.info("rollback ({}), count={}", batchDate, count);
            });
        }
    }

    private int executeSequentialFactoryTx() {
        var batchDate = config.getBatchDate();
        var factoryList = config.getSortedFactoryList();

        for (int factoryId : factoryList) {
            BenchBatchFactoryTask thread = newBenchBatchFactoryThread(batchDate, factoryId);

            thread.run(); // not 'start()'

            tryCounter.addAndGet(thread.getTryCount());
            abortCounter.addAndGet(thread.getAbortCount());
            this.itemCount += thread.getItemCount();
            addCount(thread);
        }
        return 0;
    }

    private int executeParallelSingleTx() {
        var batchDate = config.getBatchDate();
        var factoryList = config.getSortedFactoryList();

        var count = new AtomicInteger(0);
        var threadList = factoryList.stream().map(factoryId -> {
            var thread = newBenchBatchFactoryThread(batchDate, factoryId);
            return new Callable<Void>() {
                private final BenchBatchItemTask itemTask = newBenchBatchItemTask(batchDate);

                @Override
                public Void call() throws Exception {
                    int c = thread.runInTransaction(itemTask);
                    LOG.info("processed ({}, {}), count={}", batchDate, factoryId, c);
                    count.addAndGet(c);
                    return null;
                }
            };
        }).collect(Collectors.toList());

        var option = BenchBatchTxOption.of(config);
        LOG.info("tx={}", option);
        TgTmSetting setting = TgTmSetting.of(option);

        AtomicInteger tryInThisTx = new AtomicInteger(0);
        int[] exitCode = { -1 };
        dbManager.setSingleTransaction(true);
        dbManager.execute(setting, () -> {
            count.set(0);
            tryInThisTx.incrementAndGet();
            tryCounter.incrementAndGet();

            int rc = executeParallel(threadList);
            commitOrRollback(batchDate, count.get());

            exitCode[0] = rc;
        });
        this.itemCount = count.get();
        abortCounter.addAndGet(tryInThisTx.get() - 1);
        return exitCode[0];
    }

    private int executeParallelFactoryTx() {
        var batchDate = config.getBatchDate();
        var factoryList = config.getSortedFactoryList();

        List<BenchBatchFactoryTask> threadList = factoryList.stream().map(factoryId -> newBenchBatchFactoryThread(batchDate, factoryId)).collect(Collectors.toList());

        int exitCode = executeParallel(threadList);

        for (BenchBatchFactoryTask thread : threadList) {
            tryCounter.addAndGet(thread.getTryCount());
            abortCounter.addAndGet(thread.getAbortCount());
            this.itemCount += thread.getItemCount();
            addCount(thread);
        }

        return exitCode;
    }

    private int executeParallel(List<? extends Callable<Void>> threadList) {
        int exitCode = 0;

        int threadPoolSize = config.getThreadSize();
        LOG.info("threadPoolSize={}", threadPoolSize);
        ExecutorService service = ThreadUtil.newFixedThreadPool("CostAccountingBatch.thread-", threadPoolSize);

        List<Future<Void>> resultList = Collections.emptyList();
        try {
            resultList = service.invokeAll(threadList);
        } catch (InterruptedException e) {
            LOG.debug("InterruptedException", e);
            exitCode = 1;
        } finally {
            service.shutdownNow();
        }

        for (Future<Void> result : resultList) {
            try {
                result.get(); // 例外が発生していた場合にそれを取り出す
            } catch (Exception e) {
                if (dbManager.isRetryable(e)) {
                    LOG.info("task exception {}", e.getMessage());
                } else {
                    LOG.error("task exception", e);
                    exitCode |= 2;
                }
            }
        }
        return exitCode;
    }

    protected BenchBatchFactoryTask newBenchBatchFactoryThread(LocalDate batchDate, int factoryId) {
        BenchBatchFactoryTask task = new BenchBatchFactoryTask(config, dbManager, factoryId);
        return task;
    }

    private int executeStream() {
        var batchDate = config.getBatchDate();
        var factoryList = config.getSortedFactoryList();

        var threadList = new ArrayList<BenchBatchFactoryTask>();
        dbManager.execute(TX_BATCH, () -> {
            threadList.clear();
            ResultTableDao resultTableDao = dbManager.getResultTableDao();
            resultTableDao.deleteByFactories(factoryList, batchDate);

            BenchBatchFactoryTask thread = newBenchBatchFactoryThread(batchDate, -1);
            BenchBatchItemTask itemTask = newBenchBatchItemTask(batchDate);

            ItemManufacturingMasterDao itemManufacturingMasterDao = dbManager.getItemManufacturingMasterDao();
            int[] count = { 0 };
            try (Stream<ItemManufacturingMaster> stream = itemManufacturingMasterDao.selectByFactories(factoryList, batchDate)) {
                stream.forEach(manufact -> {
                    count[0]++;
                    itemTask.execute(manufact);
                    if (count[0] % 10 == 0) {
                        LOG.info("executeStream progress {}", count[0]);
                    }
                });
            }

            thread.commitOrRollback(count[0]);
            addCount(thread);
            threadList.add(thread);
        });
        for (var thread : threadList) {
            this.itemCount += thread.getItemCount();
        }
        return 0;
    }

    private int executeQueue() {
        var batchDate = config.getBatchDate();
        var factoryList = config.getSortedFactoryList();

        ResultTableDao resultTableDao = dbManager.getResultTableDao();

        ConcurrentLinkedDeque<ItemManufacturingMaster> queue = dbManager.execute(TX_BATCH, () -> {
            ConcurrentLinkedDeque<ItemManufacturingMaster> q;
            resultTableDao.deleteByFactories(factoryList, batchDate);

            ItemManufacturingMasterDao itemManufacturingMasterDao = dbManager.getItemManufacturingMasterDao();
            try (Stream<ItemManufacturingMaster> stream = itemManufacturingMasterDao.selectByFactories(factoryList, batchDate)) {
                q = stream.collect(Collectors.toCollection(ConcurrentLinkedDeque::new));
            }
            return q;
        });

        int size = 8;
        ExecutorService service = ThreadUtil.newFixedThreadPool("CostAccountingBatch.thread-", size);
        List<Callable<BenchBatchFactoryTask>> list = Stream.generate(() -> new Callable<BenchBatchFactoryTask>() {

            @Override
            public BenchBatchFactoryTask call() throws Exception {
                BenchBatchFactoryTask thread = newBenchBatchFactoryThread(batchDate, -1);
                BenchBatchItemTask itemTask = newBenchBatchItemTask(batchDate);

                dbManager.execute(TX_BATCH, () -> {
                    int[] count = { 0 };
                    for (;;) {
                        ItemManufacturingMaster manufact = queue.pollLast();
                        if (manufact == null) {
                            break;
                        }
                        count[0]++;
                        itemTask.execute(manufact);
                    }

                    thread.commitOrRollback(count[0]);
                    addCount(thread);
                });
                return thread;
            }
        }).limit(size).collect(Collectors.toList());

        int exitCode = 0;
        List<Future<BenchBatchFactoryTask>> resultList = Collections.emptyList();
        try {
            resultList = service.invokeAll(list);
        } catch (InterruptedException e) {
            LOG.debug("InterruptedException", e);
            exitCode = 1;
        } finally {
            service.shutdown();
        }
        for (Future<BenchBatchFactoryTask> result : resultList) {
            try {
                BenchBatchFactoryTask thread = result.get(); // 例外が発生していた場合にそれを取り出す
                this.itemCount += thread.getItemCount();
            } catch (Exception e) {
                if (dbManager.isRetryable(e)) {
                    LOG.info("task exception {}", e.getMessage());
                } else {
                    LOG.error("task exception", e);
                    exitCode |= 2;
                }
            }
        }
        return exitCode;
    }

    // TODO delete executeForDebug1()
    private int executeForDebug1() {
        var batchDate = config.getBatchDate();
        int factoryId = 1;
        int productId = 345859;

        ItemManufacturingMasterDao itemManufacturingMasterDao = dbManager.getItemManufacturingMasterDao();
        ResultTableDao resultTableDao = dbManager.getResultTableDao();

        BenchBatchItemTask itemTask = newBenchBatchItemTask(batchDate);

        dbManager.execute(TX_BATCH, () -> {
            ItemManufacturingMaster manufact = itemManufacturingMasterDao.selectById(factoryId, productId, batchDate);

            resultTableDao.deleteByProductId(factoryId, batchDate, productId);

            itemTask.execute(manufact);
        });
        return 0;
    }

    protected BenchBatchItemTask newBenchBatchItemTask(LocalDate batchDate) {
        return new BenchBatchItemTask(dbManager, batchDate);
    }

    protected void addCount(BenchBatchFactoryTask thread) {
        commitCount.addAndGet(thread.getCommitCount());
        rollbackCount.addAndGet(thread.getRollbackCount());
    }

    public int getItemCount() {
        return this.itemCount;
    }

    public int getTryCount() {
        return tryCounter.get();
    }

    public int getAbortCount() {
        return abortCounter.get();
    }
}
