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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.arrow.ArrowAllocation;
import org.apache.iceberg.arrow.vectorized.ColumnarBatch;
import org.apache.iceberg.arrow.vectorized.VectorizedTableScanIterable;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PartitionUtil;

/**
 * JNI 入口 — C/C++ 通过 JNI 调用此类的方法来读取 Iceberg 表.
 *
 * <p>自动选择读取路径:
 *
 * <ul>
 *   <li>无 delete file → 向量化 Arrow 路径 (零拷贝, 高性能)
 *   <li>有 delete file (MOR) → 行式读取路径 (自动应用 delete 过滤)
 * </ul>
 *
 * <p>支持三种表加载模式:
 *
 * <ul>
 *   <li><b>Catalog 模式</b> (推荐): 通过 {@code catalogType} + {@code catalogProps}
 *   <li><b>直接路径模式</b>: 通过 {@code warehouse} + {@code tableId}
 *   <li><b>Metadata 直读模式</b>: 直接指定 metadata.json 路径
 * </ul>
 *
 * <p>读取的数据通过 Arrow C Data Interface 以零拷贝方式导出到 C/C++ 侧.
 *
 * <p>JSON 配置示例:
 *
 * <pre>{@code
 * // Catalog 模式 (REST + S3)
 * {
 *   "catalogType": "rest",
 *   "catalogProps": {
 *     "type": "rest",
 *     "uri": "https://catalog.mycompany.com/v1",
 *     "warehouse": "s3://my-bucket/warehouse",
 *     "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"
 *   },
 *   "tableId": "db.table",
 *   "columns": ["id", "name"],
 *   "filter": "id > 0"
 * }
 * }</pre>
 */
public class NativeIcebergReader implements AutoCloseable {

  static final int ROW_BATCH_SIZE = 1024;

  private final BufferAllocator allocator;
  private final ObjectMapper objectMapper;

  // 向量化路径
  private VectorizedTableScanIterable vectorizedIterable;
  private CloseableIterator<ColumnarBatch> vectorizedIterator;

  // 行式路径 (MOR fallback)
  private CloseableIterable<Record> rowIterable;
  private Iterator<Record> rowIterator;
  private List<Types.NestedField> rowFields;

  // 模式标志
  private boolean rowBased;

  // getSchema 是否已经消耗了第一批数据 (向量化路径)
  private boolean batchCached;
  private int     batchCachedRows;

  // 导出的 C 结构体
  private ArrowArray exportedArray;
  private ArrowSchema exportedSchema;

  public NativeIcebergReader() {
    this.allocator = ArrowAllocation.rootAllocator();
    this.objectMapper = new ObjectMapper();
  }

  // ──────────────────────────────────────────────
  // JNI entry points
  // ──────────────────────────────────────────────

  /**
   * C 侧调用: 打开 Iceberg 表.
   *
   * @param configJson  表定位 + 存储凭证 JSON
   * @param filterJson  Iceberg 表达式 JSON (可为 null)
   * @return 0=成功, -1=失败
   */
  public int openTable(String configJson, String filterJson) {
    try {
      System.err.println("[NativeIcebergReader] configJson: " + configJson);
      TableConfig config = objectMapper.readValue(configJson, TableConfig.class);
      Table table = loadTable(config);

      TableScan scan = table.newScan();
      Schema projected = null;
      if (config.columns != null && config.columns.length > 0) {
        projected = projectColumns(table.schema(), config.columns);
        scan = scan.project(projected);
      }
      if (filterJson != null && !filterJson.isEmpty()) {
        scan = scan.filter(
            org.apache.iceberg.expressions.ExpressionParser.fromJson(filterJson));
      }

      // 根据是否有 delete file 选择读取路径
      if (hasDeleteFiles(scan)) {
        initRowBased(table, projected != null ? projected : table.schema());
      } else {
        initVectorized(scan);
      }
      return 0;
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] openTable 失败: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  /**
   * C 侧调用: 读取下一批数据.
   *
   * @param arrowArrayPtr  {@code long[1]}, 接收 ArrowArray* (整批 struct array)
   * @param arrowSchemaPtr {@code long[1]}, 接收 ArrowSchema*
   * @return 行数 (≥0), 0 表示无更多数据, -1 表示错误
   */
  public int readNextBatch(long[] arrowArrayPtr, long[] arrowSchemaPtr) {
    if (arrowArrayPtr == null || arrowArrayPtr.length < 1
        || arrowSchemaPtr == null || arrowSchemaPtr.length < 1) {
      return -1;
    }
    try {
      return rowBased
          ? readRowBasedBatch(arrowArrayPtr, arrowSchemaPtr)
          : readVectorizedBatch(arrowArrayPtr, arrowSchemaPtr);
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] readNextBatch 失败: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  /**
   * C 侧调用: 获取 ArrowSchema (不消耗数据批次).
   * 必须在 openTable 之后、readNextBatch 之前调用.
   *
   * @param schemaPtr {@code long[1]}, 接收 ArrowSchema*
   * @return 0=成功, -1=错误
   */
  public int getSchema(long[] schemaPtr) {
    if (rowBased) {
      // 基于行的路径: 用 rowFields 构建空 schema
      try {
        VectorSchemaRoot root = recordsToArrow(rowFields, java.util.Collections.emptyList(), allocator);
        exportedSchema = ArrowSchema.allocateNew(allocator);
        Data.exportSchema(allocator, root.getSchema(), null, exportedSchema);
        schemaPtr[0] = exportedSchema.memoryAddress();
        return 0;
      } catch (Exception e) {
        System.err.println("[NativeIcebergReader] getSchema failed: " + e.getMessage());
        return -1;
      }
    }
    // 向量化路径: 预读第一批获取 schema, 缓存起来供后续 readNextBatch 使用
    try {
      if (vectorizedIterator == null || !vectorizedIterator.hasNext()) {
        // 空表, 返回空 schema
        schemaPtr[0] = 0;
        return 0;
      }
      // 预读第一批
      ColumnarBatch firstBatch = vectorizedIterator.next();
      VectorSchemaRoot root = firstBatch.createVectorSchemaRootFromVectors();
      exportedArray = ArrowArray.allocateNew(allocator);
      exportedSchema = ArrowSchema.allocateNew(allocator);
      Data.exportVectorSchemaRoot(allocator, root, null, exportedArray, exportedSchema);
      schemaPtr[0] = exportedSchema.memoryAddress();
      this.batchCached = true;
      this.batchCachedRows = firstBatch.numRows();
      return 0;
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] getSchema failed: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  /** C 侧调用: 释放当前批次的导出资源. */
  public void releaseBatch() {
    releaseExports();
  }

  /** C 侧调用: 关闭读取器. */
  @Override
  public void close() {
    releaseExports();
    closeQuietly(vectorizedIterator);
    closeQuietly(vectorizedIterable);
    closeQuietly(rowIterable);
  }

  // ──────────────────────────────────────────────
  // Package-private method for testing
  // ──────────────────────────────────────────────

  int openTable(Table table, String[] columns) {
    try {
      TableScan scan = table.newScan();
      Schema projected = null;
      if (columns != null && columns.length > 0) {
        projected = projectColumns(table.schema(), columns);
        scan = scan.project(projected);
      }
      if (hasDeleteFiles(scan)) {
        initRowBased(table, projected != null ? projected : table.schema());
      } else {
        initVectorized(scan);
      }
      return 0;
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] openTable 失败: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  // ──────────────────────────────────────────────
  // Read path initialization
  // ──────────────────────────────────────────────

  private boolean hasDeleteFiles(TableScan scan) {
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask task : tasks) {
        if (!task.deletes().isEmpty()) {
          return true;
        }
      }
    } catch (IOException e) {
      System.err.println("[NativeIcebergReader] 扫描文件任务失败: " + e.getMessage());
    }
    return false;
  }

  private void initVectorized(TableScan scan) {
    this.rowBased = false;
    this.batchCached = false;
    this.vectorizedIterable = new VectorizedTableScanIterable(scan);
    this.vectorizedIterator = vectorizedIterable.iterator();
  }

  private void initRowBased(Table table, Schema projected) {
    this.rowBased = true;
    this.rowFields = projected.columns();
    // 逐文件扫描，有 delete file 的任务通过 GenericDeleteFilter 过滤删除行
    CloseableIterable<FileScanTask> tasks = table.newScan().project(projected).planFiles();
    this.rowIterable =
        CloseableIterable.concat(
            Iterables.transform(
                tasks,
                task -> {
                  if (task.deletes().isEmpty()) {
                    return openFileTask(task, projected, table.io());
                  }
                  // 显式应用 GenericDeleteFilter
                  GenericDeleteFilter deletes =
                      new GenericDeleteFilter(table.io(), task, table.schema(), projected);
                  Schema readSchema = deletes.requiredSchema();
                  CloseableIterable<Record> records = openFileTask(task, readSchema, table.io());
                  records = deletes.filter(records); // 过滤已删除行
                  records = applyResidual(records, readSchema, task.residual());
                  return records;
                }));
    this.rowIterator = rowIterable.iterator();
  }

  // ──────────────────────────────────────────────
  // Vectorized batch read
  // ──────────────────────────────────────────────

  private int readVectorizedBatch(long[] arrayPtr, long[] schemaPtr) {
    if (batchCached) {
      // getSchema 已经预读了第一批, 直接返回
      batchCached = false;
      arrayPtr[0] = exportedArray.memoryAddress();
      schemaPtr[0] = exportedSchema.memoryAddress();
      return batchCachedRows;
    }
    if (vectorizedIterator == null || !vectorizedIterator.hasNext()) {
      arrayPtr[0] = 0;
      schemaPtr[0] = 0;
      return 0;
    }
    releaseExports();

    ColumnarBatch batch = vectorizedIterator.next();
    int numRows = batch.numRows();

    VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();
    exportedArray = ArrowArray.allocateNew(allocator);
    exportedSchema = ArrowSchema.allocateNew(allocator);
    Data.exportVectorSchemaRoot(allocator, root, null, exportedArray, exportedSchema);

    arrayPtr[0] = exportedArray.memoryAddress();
    schemaPtr[0] = exportedSchema.memoryAddress();
    return numRows;
  }

  // ──────────────────────────────────────────────
  // Row-based batch read (MOR fallback)
  // ──────────────────────────────────────────────

  private int readRowBasedBatch(long[] arrayPtr, long[] schemaPtr) {
    if (rowIterator == null || !rowIterator.hasNext()) {
      arrayPtr[0] = 0;
      schemaPtr[0] = 0;
      return 0;
    }
    releaseExports();

    List<Record> records = new ArrayList<>(ROW_BATCH_SIZE);
    for (int i = 0; i < ROW_BATCH_SIZE && rowIterator.hasNext(); i++) {
      records.add(rowIterator.next());
    }

    VectorSchemaRoot root = recordsToArrow(rowFields, records, allocator);
    exportedArray = ArrowArray.allocateNew(allocator);
    exportedSchema = ArrowSchema.allocateNew(allocator);
    Data.exportVectorSchemaRoot(allocator, root, null, exportedArray, exportedSchema);

    arrayPtr[0] = exportedArray.memoryAddress();
    schemaPtr[0] = exportedSchema.memoryAddress();
    return records.size();
  }

  // ──────────────────────────────────────────────
  // Row → Arrow conversion
  // ──────────────────────────────────────────────

  private static VectorSchemaRoot recordsToArrow(
      List<Types.NestedField> fields, List<Record> records, BufferAllocator alloc) {
    List<FieldVector> vectors = new ArrayList<>(fields.size());
    for (Types.NestedField field : fields) {
      vectors.add(createVector(field, alloc));
    }
    for (FieldVector v : vectors) {
      v.setInitialCapacity(records.size());
      v.allocateNew();
    }
    for (int row = 0; row < records.size(); row++) {
      Record record = records.get(row);
      for (int i = 0; i < fields.size(); i++) {
        setVectorValue(vectors.get(i), row, record.getField(fields.get(i).name()));
      }
    }
    VectorSchemaRoot root = VectorSchemaRoot.of(vectors.toArray(new FieldVector[0]));
    root.setRowCount(records.size());
    return root;
  }

  private static FieldVector createVector(Types.NestedField field, BufferAllocator alloc) {
    ArrowType arrowType = toArrowType(field.type());
    FieldType fieldType = field.isRequired()
        ? FieldType.notNullable(arrowType)
        : FieldType.nullable(arrowType);
    return new Field(field.name(), fieldType, null).createVector(alloc);
  }

  private static ArrowType toArrowType(org.apache.iceberg.types.Type iceType) {
    switch (iceType.typeId()) {
      case INTEGER:
        return new ArrowType.Int(32, true);
      case LONG:
        return new ArrowType.Int(64, true);
      case FLOAT:
        return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
      case DOUBLE:
        return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
      case STRING:
        return new ArrowType.Utf8();
      case BOOLEAN:
        return new ArrowType.Bool();
      case BINARY:
        return new ArrowType.Binary();
      case DATE:
        return new ArrowType.Date(DateUnit.DAY);
      case TIME:
        return new ArrowType.Time(TimeUnit.MICROSECOND, 64);
      case TIMESTAMP:
        return new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
      case DECIMAL:
        Types.DecimalType dt = (Types.DecimalType) iceType;
        return new ArrowType.Decimal(dt.precision(), dt.scale(), 128);
      default:
        throw new IllegalArgumentException("Unsupported Iceberg type: " + iceType);
    }
  }

  private static void setVectorValue(FieldVector vector, int index, Object value) {
    if (value == null) {
      vector.setNull(index);
      return;
    }
    if (vector instanceof IntVector) {
      ((IntVector) vector).setSafe(index, (Integer) value);
    } else if (vector instanceof BigIntVector) {
      ((BigIntVector) vector).setSafe(index, (Long) value);
    } else if (vector instanceof Float4Vector) {
      ((Float4Vector) vector).setSafe(index, (Float) value);
    } else if (vector instanceof Float8Vector) {
      ((Float8Vector) vector).setSafe(index, (Double) value);
    } else if (vector instanceof VarCharVector) {
      ((VarCharVector) vector).setSafe(index,
          value.toString().getBytes(StandardCharsets.UTF_8));
    } else if (vector instanceof BitVector) {
      ((BitVector) vector).setSafe(index, (Boolean) value ? 1 : 0);
    } else if (vector instanceof VarBinaryVector) {
      if (value instanceof ByteBuffer) {
        ByteBuffer bb = (ByteBuffer) value;
        byte[] bytes = new byte[bb.remaining()];
        bb.get(bytes);
        ((VarBinaryVector) vector).setSafe(index, bytes);
      } else if (value instanceof byte[]) {
        ((VarBinaryVector) vector).setSafe(index, (byte[]) value);
      }
    } else if (vector instanceof DateDayVector) {
      ((DateDayVector) vector).setSafe(index,
          (int) ((LocalDate) value).toEpochDay());
    } else if (vector instanceof TimeMicroVector) {
      ((TimeMicroVector) vector).setSafe(index,
          ((LocalTime) value).toNanoOfDay() / 1000);
    } else if (vector instanceof TimeStampMicroTZVector) {
      long micros;
      if (value instanceof OffsetDateTime) {
        micros = ((OffsetDateTime) value).toInstant().toEpochMilli() * 1000;
      } else if (value instanceof LocalDateTime) {
        micros = ((LocalDateTime) value).toInstant(ZoneOffset.UTC).toEpochMilli() * 1000;
      } else {
        micros = 0;
      }
      ((TimeStampMicroTZVector) vector).setSafe(index, micros);
    } else {
      vector.setNull(index);
    }
  }

  // ──────────────────────────────────────────────
  // Internal helpers
  // ──────────────────────────────────────────────

  private void releaseExports() {
    if (exportedArray != null) {
      exportedArray.close();
      exportedArray = null;
    }
    if (exportedSchema != null) {
      exportedSchema.close();
      exportedSchema = null;
    }
  }

  /** 打开 Iceberg 数据文件，返回行式记录迭代器 */
  private static CloseableIterable<Record> openFileTask(
      FileScanTask task, Schema schema, FileIO io) {
    InputFile input = io.newInputFile(task.file().location().toString());
    return FormatModelRegistry.readBuilder(task.file().format(), Record.class, input)
        .project(schema)
        .idToConstant(
            PartitionUtil.constantsMap(task, IdentityPartitionConverters::convertConstant))
        .split(task.start(), task.length())
        .filter(task.residual())
        .build();
  }

  /** 应用剩余谓词过滤 (pushdown 后未被 partition 过滤掉的部分) */
  private static CloseableIterable<Record> applyResidual(
      CloseableIterable<Record> records, Schema recordSchema, Expression residual) {
    if (residual != null && residual != Expressions.alwaysTrue()) {
      InternalRecordWrapper wrapper = new InternalRecordWrapper(recordSchema.asStruct());
      Evaluator filter = new Evaluator(recordSchema.asStruct(), residual, true);
      return CloseableIterable.filter(
          records, record -> filter.eval(wrapper.wrap(record)));
    }
    return records;
  }

  private static void closeQuietly(AutoCloseable c) {
    if (c != null) {
      try {
        c.close();
      } catch (Exception ignored) {
        // ignore
      }
    }
  }

  private Table loadTable(TableConfig config) throws Exception {
    if (config.metadataPath != null && !config.metadataPath.isEmpty()) {
      Configuration hadoopConf = new Configuration();
      if (config.catalogProps != null) {
        for (Map.Entry<String, String> e : config.catalogProps.entrySet()) {
          if (e.getKey().startsWith("fs.") || e.getKey().startsWith("s3.")) {
            hadoopConf.set(e.getKey(), e.getValue());
          }
        }
      }
      org.apache.iceberg.hadoop.HadoopFileIO io =
          new org.apache.iceberg.hadoop.HadoopFileIO(hadoopConf);
      org.apache.iceberg.TableMetadata metadata =
          org.apache.iceberg.TableMetadataParser.read(io, config.metadataPath);
      org.apache.iceberg.StaticTableOperations ops =
          new org.apache.iceberg.StaticTableOperations(metadata, io);
      return new org.apache.iceberg.BaseTable(ops, config.metadataPath);
    } else if (config.catalogType != null && !config.catalogType.isEmpty()) {
      Map<String, String> catProps = new HashMap<>(config.catalogProps);
      if (!catProps.containsKey("type")) {
        catProps.put("type", config.catalogType);
      }
      Catalog catalog =
          CatalogUtil.buildIcebergCatalog("native-reader", catProps, new Configuration());
      return catalog.loadTable(TableIdentifier.parse(config.tableId));
    } else {
      String warehouse = config.catalogProps.get("warehouse");
      String tablePath = warehouse + "/" + config.tableId;

      Configuration hadoopConf = new Configuration();
      if (config.catalogProps != null) {
        for (Map.Entry<String, String> e : config.catalogProps.entrySet()) {
          if (e.getKey().startsWith("fs.") || e.getKey().startsWith("s3.")) {
            hadoopConf.set(e.getKey(), e.getValue());
          }
        }
      }
      org.apache.iceberg.hadoop.HadoopTables tables =
          new org.apache.iceberg.hadoop.HadoopTables(hadoopConf);
      return tables.load(tablePath);
    }
  }

  private static Schema projectColumns(Schema tableSchema, String[] columns) {
    List<Types.NestedField> selected = new ArrayList<>();
    for (String col : columns) {
      Types.NestedField field = tableSchema.findField(col);
      if (field != null) {
        selected.add(field);
      }
    }
    return selected.isEmpty() ? tableSchema : new Schema(selected);
  }

  // ──────────────────────────────────────────────
  // Config
  // ──────────────────────────────────────────────

  public static class TableConfig {
    public String catalogType;
    public Map<String, String> catalogProps;
    public String tableId;
    public String metadataPath;
    public String[] columns;
    public String filter;
  }
}
