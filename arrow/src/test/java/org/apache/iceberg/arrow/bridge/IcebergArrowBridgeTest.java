/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.arrow.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.util.List;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.arrow.vectorized.ColumnVector;
import org.apache.iceberg.arrow.vectorized.ColumnarBatch;
import org.apache.iceberg.arrow.vectorized.VectorizedTableScanIterable;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Arrow C Data Interface 最小化验证测试.
 *
 * <p>验证三条核心链路:
 *
 * <ol>
 *   <li>{@code arrow-c-data} 依赖正确引入, 编译通过
 *   <li>{@link IcebergArrowBridge} 能读取 Iceberg 表并通过 {@link Data#exportVector} 导出
 *   <li>{@link Data#exportVector} → {@link Data#importVector} 往返后数据一致
 * </ol>
 *
 * <p>数据流: 写入 3 行 Parquet 数据 → Iceberg 向量化读取 → 导出为 ArrowArray/ArrowSchema C 结构体指针 →
 * 验证指针非空, 再导入回来验证数据不变.
 */
public class IcebergArrowBridgeTest {

  // 测试表结构: id (int, 必填), name (string, 可选)
  private static final Schema TEST_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "name", Types.StringType.get()));

  @TempDir private File tempDir;

  /**
   * 测试 1 — Bridge 端到端: 写表 → 通过 Bridge 读取 → exportVector 导出 → 验证指针非零.
   *
   * <p>这个测试对应 C/C++ 通过 JNI 调用时的完整 Java 侧流程.
   */
  @Test
  public void testBridgeReadAndExport() throws Exception {
    System.out.println("========== 测试 1: IcebergArrowBridge 端到端 ==========");

    // Step 1: 创建测试表并写入数据 (输入)
    Table table = createTestTable();
    writeTestData(table);
    System.out.println("[测试] 输入数据: 3 行 -> (1, alice), (2, bob), (3, carol)");
    System.out.println("[测试] 表路径: " + table.location());

    // Step 2: 通过 Bridge 读取并导出
    try (IcebergArrowBridge bridge = new IcebergArrowBridge()) {
      bridge.openTable(table, TEST_SCHEMA);

      int totalRows = 0;
      int totalBatches = 0;

      while (bridge.readNextBatch()) {
        totalBatches++;
        int batchRows = bridge.numRows();
        int numCols = bridge.numColumns();
        totalRows += batchRows;

        System.out.println("[测试] 批次 " + totalBatches + ": " + batchRows + " 行, " + numCols + " 列");

        // Step 3: 验证导出的 C 结构体指针全部非零
        for (int i = 0; i < numCols; i++) {
          long arrayPtr = bridge.getArrowArrayPointer(i);
          long schemaPtr = bridge.getArrowSchemaPointer(i);
          System.out.printf(
              "[测试]   列[%d] ArrowArray*: 0x%016x, ArrowSchema*: 0x%016x%n",
              i, arrayPtr, schemaPtr);

          assertThat(arrayPtr)
              .as("列 %d 的 ArrowArray 指针不能为 0", i)
              .isNotZero();
          assertThat(schemaPtr)
              .as("列 %d 的 ArrowSchema 指针不能为 0", i)
              .isNotZero();
          System.out.println("[测试]   列[" + i + "] 指针验证通过 ✓");
        }

        bridge.releaseBatch();
      }

      // Step 4: 验证总行数
      assertThat(totalBatches).isGreaterThan(0);
      assertThat(totalRows).isEqualTo(3);
      System.out.println("[测试] 输出: 共 " + totalBatches + " 批, " + totalRows + " 行");
    }

    System.out.println("[测试] testBridgeReadAndExport 通过 ✓");
  }

  /**
   * 测试 2 — exportVector / importVector 往返: 直接从 ColumnarBatch 取出 FieldVector, 导出到 C
   * 结构体再导入回来, 逐行验证数据不变.
   */
  @Test
  public void testExportImportRoundTrip() throws Exception {
    System.out.println("========== 测试 2: exportVector / importVector 往返 ==========");

    Table table = createTestTable();
    writeTestData(table);
    System.out.println("[测试] 输入数据: 3 行 -> (1, alice), (2, bob), (3, carol)");

    try (VectorizedTableScanIterable iterable =
        new VectorizedTableScanIterable(table.newScan().project(TEST_SCHEMA))) {

      for (ColumnarBatch batch : iterable) {
        System.out.println("[测试] 读取到批次: " + batch.numRows() + " 行, " + batch.numCols() + " 列");

        // 对每一列做 export → import 往返
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
          for (int i = 0; i < batch.numCols(); i++) {
            ColumnVector colVec = batch.column(i);
            FieldVector original = colVec.getFieldVector();
            String colName = original.getName();
            System.out.println(
                "[测试]   列[" + i + "] name=" + colName + ", 行数=" + original.getValueCount());

            // A. 导出: FieldVector → C 结构体 (堆外内存)
            ArrowArray cArray = ArrowArray.allocateNew(allocator);
            ArrowSchema cSchema = ArrowSchema.allocateNew(allocator);
            Data.exportVector(allocator, original, null, cArray, cSchema);

            long arrayPtr = cArray.memoryAddress();
            long schemaPtr = cSchema.memoryAddress();
            System.out.printf(
                "[测试]     导出: ArrowArray*: 0x%016x, ArrowSchema*: 0x%016x%n",
                arrayPtr, schemaPtr);

            // B. 导入: C 结构体 → FieldVector (注意: importVector 会接管所有权, 释放 cArray/cSchema)
            // Arrow 15.0.2 的 API 是 4 参数, 第 4 参数 CDataDictionaryProvider 传 null
            FieldVector imported =
                Data.importVector(allocator, cArray, cSchema, null);
            System.out.println("[测试]     导入: 还原为 FieldVector, 行数=" + imported.getValueCount());

            // C. 逐行对比原始数据和往返后数据
            System.out.print("[测试]     数据对比: ");
            if (imported instanceof IntVector) {
              IntVector origInt = (IntVector) original;
              IntVector impInt = (IntVector) imported;
              for (int r = 0; r < imported.getValueCount(); r++) {
                int origVal = origInt.get(r);
                int impVal = impInt.get(r);
                assertThat(impVal).isEqualTo(origVal);
                System.out.print(origVal);
                if (r < imported.getValueCount() - 1) {
                  System.out.print(", ");
                }
              }
            } else if (imported instanceof VarCharVector) {
              VarCharVector origStr = (VarCharVector) original;
              VarCharVector impStr = (VarCharVector) imported;
              for (int r = 0; r < imported.getValueCount(); r++) {
                String origVal = origStr.getObject(r).toString();
                String impVal = impStr.getObject(r).toString();
                assertThat(impVal).isEqualTo(origVal);
                System.out.print(origVal);
                if (r < imported.getValueCount() - 1) {
                  System.out.print(", ");
                }
              }
            }
            System.out.println();
            System.out.println("[测试]     往返验证通过 ✓");

            imported.close();
          }
        }
      }
    }

    System.out.println("[测试] testExportImportRoundTrip 通过 ✓");
  }

  /**
   * 测试 3 — 删除数据后的读取行为 (MOR / Merge-on-Read 模式).
   *
   * <p>Iceberg 的删除有两种模式:
   *
   * <ul>
   *   <li><b>COW (Copy-on-Write)</b>: 通过 {@code table.newDelete().deleteFromRowFilter()} 触发.
   *       重写数据文件, 物理删除行. 删除后没有 delete file. 向量化 Arrow 路径完全正常.
   *   <li><b>MOR (Merge-on-Read)</b>: 通过 {@code table.newRowDelta().addDeletes()} 添加 delete file.
   *       原数据文件不动, 只写一个 delete file 标记哪些行被删. 读取时需要 apply delete file.
   * </ul>
   *
   * <p>本测试验证 MOR 模式: 添加 delete file 后, 向量化路径 ({@link VectorizedTableScanIterable})
   * 会抛出 {@link UnsupportedOperationException}, 因为该路径不支持 apply delete file.
   *
   * <p>而 COW 模式不受影响 — 因为 COW 没有 delete file, 向量化路径可以正常工作.
   */
  @Test
  public void testDeleteFileBehavior() throws Exception {
    System.out.println("========== 测试 3: 删除数据后的读取行为 ==========");

    // Step 1: 创建表 (format v2 才支持行级删除) 并写入数据
    Table table = createTestTableWithV2Format();
    writeTestData(table);
    System.out.println("[测试] 写入 1 个 Parquet 文件, 3 行:");
    System.out.println("[测试]   (1, alice), (2, bob), (3, carol)");

    // Step 2: 通过 RowDelta 往表元数据中添加一个 delete file
    // 注意: 这里只添加元数据对象, 不写实际的 delete Parquet 文件.
    // 这足以让 Scan 任务包含 delete file, 触发向量化读取器的报错.
    // 在实际生产中, delete file 的内容由 Spark/Flink 等引擎写入.
    org.apache.iceberg.DeleteFile deleteFile =
        org.apache.iceberg.FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withPath(table.location() + "/data/delete-" + java.util.UUID.randomUUID() + ".parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .build();
    table.newRowDelta().addDeletes(deleteFile).commit();
    System.out.println("[测试] 通过 RowDelta 添加了一个 position delete file 元数据");
    System.out.println("[测试]   -> delete file 路径: " + deleteFile.path());
    System.out.println("[测试]   -> 原始 Parquet 文件未被修改, 数据仍在磁盘上");
    System.out.println("[测试]   -> 这就是 Iceberg 的 \"非物理删除\" 机制");
    System.out.println("[测试]   -> 实际生产由 Spark/Flink 等引擎写入 delete file 内容");

    // Step 3: 尝试用向量化读取 (VectorizedTableScanIterable) → 应该报错
    System.out.println("[测试] 尝试向量化读取...");
    assertThatThrownBy(
            () -> {
              try (VectorizedTableScanIterable iterable =
                  new VectorizedTableScanIterable(table.newScan().project(TEST_SCHEMA))) {
                iterable.iterator().next();
              }
            })
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot read files that require applying delete files");
    System.out.println("[测试]   -> 向量化读取抛出异常: UnsupportedOperationException");
    System.out.println("[测试]   -> 错误信息: Cannot read files that require applying delete files");
    System.out.println("[测试]   -> 验证通过: 向量化路径不支持 delete file ✓");
    System.out.println("[测试]   -> 原因: ArrowReader 检测到 scan task 中有 delete file");
    System.out.println("[测试]   -> 这是 Iceberg 的已知限制 (issue #2487)");

    // Step 4: 检查扫描任务 — 验证 delete file 确实存在
    System.out.println("[测试] 检查扫描任务中的 delete file...");
    int deleteFileCount = 0;
    for (org.apache.iceberg.FileScanTask task : table.newScan().planFiles()) {
      deleteFileCount += task.deletes().size();
    }
    assertThat(deleteFileCount).isGreaterThan(0);
    System.out.println("[测试]   -> 扫描任务包含 " + deleteFileCount + " 个 delete file");
    System.out.println("[测试]   -> 说明 Iceberg 不是物理删除, 而是标记删除 ✓");

    System.out.println("[测试] testDeleteFileBehavior 通过 ✓");
    System.out.println();
    System.out.println("[测试] ====== 结论 ======");
    System.out.println("[测试] Iceberg 有两种删除模式:");
    System.out.println("[测试]   COW (Copy-on-Write):  重写数据文件, 物理删除. 无 delete file.");
    System.out.println("[测试]        -> 向量化 Arrow 路径完全正常 ✓");
    System.out.println("[测试]   MOR (Merge-on-Read): 写 delete file 标记删除. 原文件不动.");
    System.out.println("[测试]        -> 向量化 Arrow 路径不支持, 必须用行式读取或先 Compaction");
    System.out.println("[测试] 本测试使用的是 MOR 模式 (RowDelta).");
    System.out.println("[测试] 对于 MOR 表, 有三种选择:");
    System.out.println("[测试]   a. 回退到 Iceberg 标准行式读取 (Spark/Flink)");
    System.out.println("[测试]   b. 先做 Compaction, 将 delete file 合并到数据文件");
    System.out.println("[测试]   c. 改用 COW 模式删除 (deleteFromRowFilter)");
  }

  /** 用 HadoopTables 创建临时 Iceberg 表 (Parquet 格式, 无分区) */
  private Table createTestTable() {
    HadoopTables tables = new HadoopTables();
    Table table =
        tables.create(
            TEST_SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            ImmutableMap.of("write.format.default", FileFormat.PARQUET.name()),
            tempDir.toURI().toString());
    System.out.println("[测试] 创建表: " + table.location());
    return table;
  }

  /** 同 createTestTable, 但指定 format v2 (支持行级删除 / delete file) */
  private Table createTestTableWithV2Format() {
    HadoopTables tables = new HadoopTables();
    Table table =
        tables.create(
            TEST_SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            ImmutableMap.of(
                "write.format.default",
                FileFormat.PARQUET.name(),
                org.apache.iceberg.TableProperties.FORMAT_VERSION,
                "2"),
            tempDir.toURI().toString());
    System.out.println("[测试] 创建表 (format v2): " + table.location());
    return table;
  }

  /** 向表中写入测试数据 (3 行 Parquet) */
  private void writeTestData(Table table) throws IOException {
    List<Record> records =
        Lists.newArrayList(
            createRecord(1, "alice"),
            createRecord(2, "bob"),
            createRecord(3, "carol"));

    // 写 Parquet 文件
    File parquetFile = File.createTempFile("junit", null, tempDir);
    assertThat(parquetFile.delete()).isTrue();

    FileAppender<Record> appender =
        Parquet.write(Files.localOutput(parquetFile))
            .schema(TEST_SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .build();
    try {
      appender.addAll(records);
    } finally {
      appender.close();
    }
    System.out.println("[测试] 写入 Parquet 文件: " + parquetFile.getAbsolutePath());

    // 将文件注册到 Iceberg 元数据
    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withInputFile(Files.localInput(parquetFile))
            .withRecordCount(records.size())
            .withFormat(FileFormat.PARQUET)
            .build();
    table.newAppend().appendFile(dataFile).commit();
    System.out.println("[测试] 数据已提交, 共 " + records.size() + " 行");
  }

  private static Record createRecord(int id, String name) {
    Record rec = GenericRecord.create(TEST_SCHEMA);
    rec.setField("id", id);
    rec.setField("name", name);
    return rec;
  }
}
