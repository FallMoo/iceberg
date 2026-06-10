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
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.arrow.vectorized.ColumnVector;
import org.apache.iceberg.arrow.vectorized.ColumnarBatch;
import org.apache.iceberg.arrow.vectorized.VectorizedTableScanIterable;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * NativeIcebergReader + Arrow C Data Interface 验证测试.
 *
 * <p>覆盖:
 *
 * <ol>
 *   <li>无 delete file → 向量化路径 (零拷贝)
 *   <li>有 delete file (MOR) → 行式路径 (自动 delete 过滤)
 *   <li>export/import 往返数据一致
 * </ol>
 */
public class IcebergArrowBridgeTest {

  private static final Schema TEST_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "name", Types.StringType.get()));

  @TempDir private File tempDir;

  // ──────────────────────────────────────────────
  // Test 1: No delete files — vectorized path
  // ──────────────────────────────────────────────

  @Test
  public void testReadWithoutDeletes() throws Exception {
    System.out.println("========== 测试 1: 无 delete file → 向量化路径 ==========");

    Table table = createTestTable();
    writeTestData(table);

    try (NativeIcebergReader reader = new NativeIcebergReader()) {
      assertThat(reader.openTable(table, new String[] {"id", "name"})).isEqualTo(0);

      long[] arrayPtr = new long[1];
      long[] schemaPtr = new long[1];
      int totalRows = 0;
      int totalBatches = 0;

      int rows;
      while ((rows = reader.readNextBatch(arrayPtr, schemaPtr)) > 0) {
        totalBatches++;
        totalRows += rows;
        assertThat(arrayPtr[0]).as("ArrowArray 指针不能为 0").isNotZero();
        assertThat(schemaPtr[0]).as("ArrowSchema 指针不能为 0").isNotZero();
        reader.releaseBatch();
      }

      assertThat(totalBatches).isGreaterThan(0);
      assertThat(totalRows).isEqualTo(3);
    }

    System.out.println("[测试] testReadWithoutDeletes 通过 ✓");
  }

  // ──────────────────────────────────────────────
  // Test 2: MOR — reader auto-falls back to row-based
  // ──────────────────────────────────────────────

  @Test
  public void testReadWithPositionDeletes() throws Exception {
    System.out.println("========== 测试 2: 有 delete file (MOR) → 行式路径 ==========");

    // Step 1: 创建 v2 表并写入数据
    Table table = createTestTableWithV2Format();
    DataFile dataFile = writeTestDataReturnFile(table);
    System.out.println("[测试] 输入数据: 3 行 -> (1, alice), (2, bob), (3, carol)");

    // Step 2: 写 position delete file, 删除第 2 行 (pos=1, bob)
    Schema posDeleteSchema =
        new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);
    GenericRecord posDelete = GenericRecord.create(posDeleteSchema);
    posDelete.setField("file_path", dataFile.location());
    posDelete.setField("pos", 1L);

    File deleteFile = File.createTempFile("pos-delete", ".parquet", tempDir);
    assertThat(deleteFile.delete()).isTrue();
    try (FileAppender<Record> appender =
        Parquet.write(Files.localOutput(deleteFile))
            .schema(posDeleteSchema)
            .createWriterFunc(GenericParquetWriter::create)
            .build()) {
      appender.add(posDelete);
    }

    DeleteFile deleteFileMeta =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath(deleteFile.getAbsolutePath())
            .withFileSizeInBytes(deleteFile.length())
            .withRecordCount(1)
            .build();
    table.newRowDelta().addDeletes(deleteFileMeta).commit();
    System.out.println("[测试] 添加 position delete file, 删除 bob (pos=1)");

    // Step 3: 用 NativeIcebergReader 读取 → 应自动 fallback 到行式路径, bob 被过滤
    try (NativeIcebergReader reader = new NativeIcebergReader()) {
      assertThat(reader.openTable(table, new String[] {"id", "name"})).isEqualTo(0);

      long[] arrayPtr = new long[1];
      long[] schemaPtr = new long[1];
      int totalRows = 0;

      int rows;
      while ((rows = reader.readNextBatch(arrayPtr, schemaPtr)) > 0) {
        totalRows += rows;
        assertThat(arrayPtr[0]).isNotZero();
        assertThat(schemaPtr[0]).isNotZero();
        reader.releaseBatch();
      }

      // 3 行中删除了 bob, 应只剩 2 行
      assertThat(totalRows).isEqualTo(2);
      System.out.println("[测试] MOR 过滤后: " + totalRows + " 行 (应为 2)");
    }

    System.out.println("[测试] testReadWithPositionDeletes 通过 ✓");
  }

  // ──────────────────────────────────────────────
  // Test 3: export/import round-trip
  // ──────────────────────────────────────────────

  @Test
  public void testExportImportRoundTrip() throws Exception {
    System.out.println("========== 测试 3: exportVector / importVector 往返 ==========");

    Table table = createTestTable();
    writeTestData(table);

    try (VectorizedTableScanIterable iterable =
        new VectorizedTableScanIterable(table.newScan().project(TEST_SCHEMA))) {

      for (ColumnarBatch batch : iterable) {
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
          for (int i = 0; i < batch.numCols(); i++) {
            ColumnVector colVec = batch.column(i);
            FieldVector original = colVec.getFieldVector();

            ArrowArray cArray = ArrowArray.allocateNew(allocator);
            ArrowSchema cSchema = ArrowSchema.allocateNew(allocator);
            Data.exportVector(allocator, original, null, cArray, cSchema);

            FieldVector imported = Data.importVector(allocator, cArray, cSchema, null);

            if (imported instanceof IntVector) {
              IntVector origInt = (IntVector) original;
              IntVector impInt = (IntVector) imported;
              for (int r = 0; r < imported.getValueCount(); r++) {
                assertThat(impInt.get(r)).isEqualTo(origInt.get(r));
              }
            } else if (imported instanceof VarCharVector) {
              VarCharVector origStr = (VarCharVector) original;
              VarCharVector impStr = (VarCharVector) imported;
              for (int r = 0; r < imported.getValueCount(); r++) {
                assertThat(impStr.getObject(r).toString())
                    .isEqualTo(origStr.getObject(r).toString());
              }
            }

            imported.close();
          }
        }
      }
    }

    System.out.println("[测试] testExportImportRoundTrip 通过 ✓");
  }

  // ──────────────────────────────────────────────
  // Helpers
  // ──────────────────────────────────────────────

  private Table createTestTable() {
    HadoopTables tables = new HadoopTables();
    return tables.create(
        TEST_SCHEMA,
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        ImmutableMap.of("write.format.default", FileFormat.PARQUET.name()),
        tempDir.toURI().toString());
  }

  private Table createTestTableWithV2Format() {
    HadoopTables tables = new HadoopTables();
    return tables.create(
        TEST_SCHEMA,
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        ImmutableMap.of(
            "write.format.default", FileFormat.PARQUET.name(),
            TableProperties.FORMAT_VERSION, "2"),
        tempDir.toURI().toString());
  }

  private void writeTestData(Table table) throws IOException {
    List<Record> records =
        Lists.newArrayList(
            createRecord(1, "alice"), createRecord(2, "bob"), createRecord(3, "carol"));

    File parquetFile = File.createTempFile("junit", null, tempDir);
    assertThat(parquetFile.delete()).isTrue();

    try (FileAppender<Record> appender =
        Parquet.write(Files.localOutput(parquetFile))
            .schema(TEST_SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .build()) {
      appender.addAll(records);
    }

    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withInputFile(Files.localInput(parquetFile))
            .withRecordCount(records.size())
            .withFormat(FileFormat.PARQUET)
            .build();
    table.newAppend().appendFile(dataFile).commit();
  }

  /** Like writeTestData but returns the DataFile for delete file construction. */
  private DataFile writeTestDataReturnFile(Table table) throws IOException {
    List<Record> records =
        Lists.newArrayList(
            createRecord(1, "alice"), createRecord(2, "bob"), createRecord(3, "carol"));

    File parquetFile = File.createTempFile("junit", ".parquet", tempDir);
    assertThat(parquetFile.delete()).isTrue();

    try (FileAppender<Record> appender =
        Parquet.write(Files.localOutput(parquetFile))
            .schema(TEST_SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .build()) {
      appender.addAll(records);
    }

    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withInputFile(Files.localInput(parquetFile))
            .withRecordCount(records.size())
            .withFormat(FileFormat.PARQUET)
            .build();
    table.newAppend().appendFile(dataFile).commit();
    return dataFile;
  }

  private static Record createRecord(int id, String name) {
    Record rec = GenericRecord.create(TEST_SCHEMA);
    rec.setField("id", id);
    rec.setField("name", name);
    return rec;
  }
}
