# C/C++ 通过 JNI 读取 Iceberg 表

## 类关系

```
C/C++ 侧 (本项目不包含)                    Java 侧 (JVM 内)
─────────────────────                    ─────────────────

main.cpp
  │ 调用 JNI
  ├── JNI_CreateJavaVM()
  ├── FindClass(NativeIcebergReader) ────→ NativeIcebergReader         [iceberg-bridge]
  │     │                                      │
  │     ├── openTable(json)  ──────────────────┤
  │     │     │                                ├── loadTable() — Catalog / 直连 / Metadata
  │     │     │                                │
  │     │     │                                └── VectorizedTableScanIterable (scan)
  │     │     │                                      │
  │     ├── readNextBatch(outPtrs) ────────────────┤
  │     │     │                                      ├── ArrowReader         [iceberg-core]
  │     │     │                                      │     └── VectorizedParquetReader
  │     │     │                                      │
  │     │     │                                      ├── ColumnarBatch        [iceberg-core]
  │     │     │                                      │     └── ColumnVector[]
  │     │     │                                      │           └── FieldVector  [arrow-vector]
  │     │     │                                      │
  │     │     │                                      └── Data.exportVectorSchemaRoot() [arrow-c-data]
  │     │     │                                            │
  │     │     │   ← long[1] arrPtr + long[1] schemaPtr  │   (整批一个 pair)
  │     │     │
  │     │     │   arrow::ImportRecordBatch()  [arrow C++ libarrow.so]
  │     │     │        ↓
  │     │     │   arrow::RecordBatch
  │     │     │
  │     │     ├── releaseBatch()
  │     │     └── close()
  │     │
  │     └── DestroyJavaVM()
```

### 各模块职责

| 模块 | 类 | 职责 |
|------|-----|------|
| `iceberg-arrow / bridge` | `NativeIcebergReader` | JNI 入口，JSON 解析，表加载，向量化读取，Arrow C Data Interface 导出 |
| `iceberg-core` | `HadoopTables` | 从路径加载表元数据 |
| | `HadoopFileIO` | Hadoop 文件系统 IO |
| `iceberg-arrow` | `VectorizedTableScanIterable` | 向量化扫描（包装 `ArrowReader`） |
| | `ArrowReader` | 逐文件向量化读取 Parquet |
| | `ColumnarBatch` / `ColumnVector` | 列式批次数据容器 |
| `iceberg-parquet` | `VectorizedParquetReader` | Parquet 文件向量化读取器 |
| `arrow-vector` | `FieldVector` (IntVector, VarCharVector, …) | 单列 Arrow 数据 |
| `arrow-c-data` | `Data`, `ArrowArray`, `ArrowSchema` | 导出/导入 C 结构体 |
| `arrow-cpp` (libarrow.so) | `arrow::ImportRecordBatch` | C++ 侧还原 Arrow RecordBatch |
| `hadoop-aws` | `S3AFileSystem` | S3/MinIO 文件系统实现 |

## 调用流程

```
C/C++ 进程                         JVM 进程
═════════                         ════════

1. 启动 JVM
   JNI_CreateJavaVM()  ─────────────→  加载 fat jar

2. 打开表
   NativeIcebergReader.openTable(json)     [iceberg-bridge]
     ├── parse JSON (catalog / warehouse / columns / filter)
     ├── loadTable() — Catalog 或 HadoopTables 或 Metadata 直读
     └── new VectorizedTableScanIterable(scan)    [iceberg-core]

3. 逐批读取
   readNextBatch(long[1] arrayPtr, long[1] schemaPtr)  ────→  ArrowReader → Parquet 向量化读取    [iceberg-core]
                                           Data.exportVectorSchemaRoot()       [arrow-c-data]
                                              └── 整批导出为一个 ArrowArray (struct) + ArrowSchema
                                           ← outPtrs[0]=ArrowArray*, outPtrs[1]=ArrowSchema*

4. Arrow C++ import（零拷贝）
     arrow::ImportRecordBatch(array, schema)
       → 还原 arrow::RecordBatch（共享同一块堆外内存）

5. 处理数据
    → 计算 / RecordBatch → tuple / 过滤 / 聚合 ……

6. 释放
   releaseBatch()     ─────────────→  释放导出引用 (Array.close / Schema.close)
   close()            ─────────────→  关闭 iterator + iterable
   DestroyJavaVM()    ─────────────→  关闭 JVM
```

## 数据转换（零拷贝）

整个过程不发生数据拷贝，只在格式之间传递指针。

```
Parquet 文件 (磁盘)
      │ 向量化读取
      ▼
Arrow 堆外内存 (Java 侧, Netty 管理)
      │
      ├── FieldVector 持有引用
      │     ├─ validityBuffer → 堆外内存指针
      │     ├─ dataBuffer     → 堆外内存指针
      │     └─ getField()     → Field (类型 + 名称)
      │
      └── Data.exportVectorSchemaRoot()
            │  用 VectorSchemaRoot 的 buffers 填充 C 结构体
            ▼
          ArrowArray {                       ArrowSchema {
            length: 3,                         format: "+s",  // struct
            n_children: 2,                     children: [
            children: [                          { name: "id",   format: "i" },
              { length: 3, ... },               { name: "name", format: "u" }
              { length: 3, ... }               ]
            ]                                  }
          }
            ↑ 指针指向同一块堆外内存
            │
            │  C++ 侧: arrow::ImportRecordBatch()
            ▼
          arrow::RecordBatch (C++)
            │  与原 Java FieldVectors 共享同一块内存
            │  引用计数管理生命周期
            ▼
          计算 / 输出 / 传递给下游
```

## 导出方式: 整批 vs 逐列

旧版实现每列导出独立的 `ArrowArray`/`ArrowSchema`，C/C++ 侧需逐列 `ImportArray` 再拼接。

当前实现使用 `Data.exportVectorSchemaRoot()` 将整批导出为单个 struct 类型的 `ArrowArray`，children
为各列数据。C/C++ 侧直接 `ImportRecordBatch` 即可拿到完整的 `arrow::RecordBatch`。

```
旧 (per-column):
  for each col:
    ArrowArray* col_arr
    ArrowSchema* col_schema
  C++: ImportArray / ImportType × N 列

新 (batch-level):
  ArrowArray* batch_arr  (n_children = 列数)
  ArrowSchema* batch_schema
  C++: ImportRecordBatch 一次到位
```

## NativeIcebergReader API

详细接口定义和 JNI 调用示例见 [native-reader-api.md](native-reader-api.md)。

| 方法 | 输入 | 输出 | 说明 |
|------|------|------|------|
| `openTable` | JSON 配置字符串 | `int`（0 成功） | 打开表，初始化扫描 |
| `readNextBatch` | `long[1] arrayPtr`, `long[1] schemaPtr` | `int`（行数，0=EOF） | 读下一批，arrPtr[0]=ArrowArray*, schemaPtr[0]=ArrowSchema* |
| `releaseBatch` | — | — | 释放当前批次导出资源 |
| `close` | — | — | 关闭扫描 |

### 读取路径自动选择

- **无 delete file** → 向量化路径 (`VectorizedTableScanIterable`), 零拷贝高性能
- **有 delete file (MOR)** → 行式路径 (`IcebergGenerics`), 自动应用 delete 过滤

## JSON 配置

```json5
// 直接路径模式 (本地 / HDFS / S3)
{
  "catalogProps": {
    "warehouse": "/data/iceberg",                 // 本地
    // "warehouse": "s3a://bucket/warehouse",     // S3
    // "fs.s3a.access.key": "...",                // S3 凭证
    // "fs.s3a.endpoint": "http://..."            // MinIO
  },
  "tableId": "db/table",
  "columns": ["id", "name"]                        // 可选, 默认读全部列
}

// Catalog 模式 (REST / Hive / Glue)
{
  "catalogType": "rest",
  "catalogProps": {
    "type": "rest",
    "uri": "https://catalog.mycompany.com/v1",
    "warehouse": "s3://bucket/warehouse"
  },
  "tableId": "db.table",
  "columns": ["id", "name"]                        // 可选
}

// Metadata 直读模式 (跳过 catalog, 直接指定 metadata 文件路径)
{
  "metadataPath": "s3a://bucket/warehouse/db/table/metadata/00001-xxx.metadata.json",
  "catalogProps": {
    "fs.s3a.access.key": "...",
    "fs.s3a.endpoint": "..."
  },
  "columns": ["id", "name"]                        // 可选
}
```

## 交付物

```
arrow/build/libs/iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar  (~780MB)
```

一个 jar 包含全部依赖，本地 / HDFS / S3 / MinIO 全部开箱即用。

外部 C++ 项目集成见：`arrow/src/test/native/standalone-demo/`

## 限制 (继承自向量化 Arrow 读取路径)

* 仅 Parquet 格式
* 不支持 delete file (MOR / Merge-on-Read)
  - 这是向量化路径的限制, 不是 Iceberg 的限制
  - Iceberg 标准行式读取 (Spark/Flink/Trino 等) 完全支持 delete file
  - 存在 delete file 的表先做 Compaction 后再用此读取器
* 不支持 struct/list/map 复杂类型
