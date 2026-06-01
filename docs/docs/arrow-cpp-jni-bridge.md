# Iceberg Java SDK — C/C++ JNI Bridge via Arrow C Data Interface

## 概述

Apache Iceberg Java SDK 通过 Arrow 向量化读取 + Arrow C Data Interface + JNI 的方式，实现 C/C++ 调用 Java SDK 读取 Iceberg 表数据。

## 架构

```
┌─────────────────────────────────────────────────────────────────┐
│  C/C++ 应用                                                      │
│                                                                  │
│  输入 (发给 Java):                   输出 (从 Java 拿到):         │
│  ├─ 表配置 JSON                     ├─ int 行数                   │
│  │  {catalogType, warehouse,        ├─ long[] ArrowArray* 指针    │
│  │   tableId, columns, filter}      └─ long[] ArrowSchema* 指针   │
│  │                                                               │
│  ├─ IcebergArrowReader (C++ 封装)                                │
│  │  ├─ 启动 JVM, 调用 JNI 方法                                    │
│  │  ├─ 从 long[] 强转为 ArrowArray*/ArrowSchema*                  │
│  │  ├─ arrow::ImportType / arrow::ImportArray                     │
│  │  └─ 组装 arrow::RecordBatch  ← 最终产物, 可直接在 C++ 中使用   │
│  │                                                               │
│  │          │                                                    │
│  │          │  JNI 调用 (跨进程边界)                               │
│  │          │  输入: String (JSON), long[] (空数组)                │
│  │          │  输出: int (行数), long[] (填入了指针值)              │
│  │          ▼                                                    │
│  │                                                               │
│  │  JVM 内 (Java)                                                │
│  │  ├─ NativeIcebergReader                                      │
│  │  │   接收 JSON → 解析配置                                       │
│  │  │   输出行数 + 将 ArrowArray*/ArrowSchema* 指针填入 long[]     │
│  │  │                                                           │
│  │  ├─ IcebergArrowBridge                                       │
│  │  │   ├─ VectorizedTableScanIterable → 读取 Parquet             │
│  │  │   ├─ ColumnarBatch → 遍历列                                │
│  │  │   └─ Data.exportVector() → ArrowArray/ArrowSchema           │
│  │  │       ↑ 写入堆外内存, 拿到原生指针                            │
│  │  │                                                           │
│  │  │   复用的现有 Iceberg SDK 模块:                              │
│  │  ├─ iceberg-core / iceberg-api / iceberg-parquet              │
│  │  ├─ iceberg-arrow (ArrowReader, ColumnarBatch)                │
│  │  ├─ arrow-vector (FieldVector, VectorSchemaRoot)              │
│  │  ├─ arrow-c-data (ArrowArray, ArrowSchema, Data.export) ※新增  │
│  │  └─ arrow-memory-netty (BufferAllocator)                      │
└──────────────────────────────────────────────────────────────────┘
```

## 依赖配置

### 箭头 (Arrow) 版本

Iceberg 当前使用 Arrow `15.0.2`，已在 `gradle/libs.versions.toml` 中定义：

```toml
arrow = "15.0.2"
```

### 需要新增的依赖

在 `build.gradle` 中为 `iceberg-arrow` 模块添加 `arrow-c-data`：

```groovy
project(':iceberg-arrow') {
  dependencies {
    // ... 已有依赖 ...

    // 新增: Arrow C Data Interface, 用于导出 FieldVector 到 C ArrowArray 结构体
    implementation("org.apache.arrow:arrow-c-data:${libs.versions.arrow.get()}")
  }
}
```

### C/C++ 编译依赖

| 依赖 | 组件 |
|------|----------|
| `libjvm.so` | JNI（包含在 JDK 中） |
| `libarrow.so` | Arrow C++ |

编译参数：

```bash
g++ -shared -fPIC \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -I${ARROW_HOME}/include \
    -L${ARROW_HOME}/lib -larrow \
    -ljvm \
    -o libiceberg_native_bridge.so iceberg_native_bridge.cpp
```

## Java 侧实现

### IcebergArrowBridge.java

核心桥梁类，组合 Iceberg 的 `VectorizedTableScanIterable` 和 Arrow Java 的 `Data.exportVector`。

```java
package org.apache.iceberg.arrow.bridge;

// ※ 以下 3 个来自外部依赖 org.apache.arrow:arrow-c-data (需要新增, 当前 Iceberg 未包含)
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;

// 以下 3 个来自外部依赖 org.apache.arrow:arrow-vector (Iceberg 已包含)
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;

// 以下来自 Iceberg 自身模块 (全在本地仓库内)
import org.apache.iceberg.CatalogUtil;                      // iceberg-core
import org.apache.iceberg.Table;                            // iceberg-core
import org.apache.iceberg.TableScan;                        // iceberg-core
import org.apache.iceberg.catalog.Catalog;                  // iceberg-core
import org.apache.iceberg.catalog.TableIdentifier;          // iceberg-core
import org.apache.iceberg.arrow.vectorized.ColumnVector;    // iceberg-arrow
import org.apache.iceberg.arrow.vectorized.ColumnarBatch;   // iceberg-arrow
import org.apache.iceberg.arrow.vectorized.VectorizedTableScanIterable; // iceberg-arrow
import org.apache.iceberg.io.CloseableIterator;             // iceberg-api
import java.io.IOException;
import java.util.Map;

public class IcebergArrowBridge implements AutoCloseable {

    private final BufferAllocator allocator;
    private VectorizedTableScanIterable iterable;
    private CloseableIterator<ColumnarBatch> iterator;
    private ColumnarBatch currentBatch;

    private ArrowArray[] exportedArrays;
    private ArrowSchema[] exportedSchemas;

    public IcebergArrowBridge() {
        this.allocator = new RootAllocator(Long.MAX_VALUE);
    }

    /**
     * 打开 Iceberg 表进行读取。
     *
     * @param catalogType   "hadoop" / "hive" / "rest"
     * @param catalogProps  catalog 配置属性
     * @param tableIdentifier  格式 "namespace.table_name" 或 "namespace/table_name"
     * @param projectColumns   需要读取的列名数组
     * @param filterExpression 过滤表达式 (Iceberg SQL), 可为 null
     */
    public void openTable(
            String catalogType,
            Map<String, String> catalogProps,
            String tableIdentifier,
            String[] projectColumns,
            String filterExpression) throws Exception {

        Catalog catalog = CatalogUtil.buildIcebergCatalog(
            catalogType, catalogProps, null);
        Table table = catalog.loadTable(TableIdentifier.parse(tableIdentifier));

        TableScan scan = table.newScan();
        if (projectColumns != null && projectColumns.length > 0) {
            scan = scan.select(projectColumns);
        }
        if (filterExpression != null && !filterExpression.isEmpty()) {
            scan = scan.filter(ExpressionsParser.parse(filterExpression));
        }

        this.iterable = new VectorizedTableScanIterable(scan);
        this.iterator = iterable.iterator();
    }

    /**
     * 读取下一批数据并通过 Arrow C Data Interface 导出。
     *
     * @return true 如果有数据可读, false 表示结束
     */
    public boolean readNextBatch() {
        // iterator → 已有 (iceberg-core 的 CloseableIterator)
        if (iterator == null || !iterator.hasNext()) {
            return false;
        }

        // iterator.next() → 已有 (VectorizedTableScanIterable 返回)
        currentBatch = iterator.next();             // ColumnarBatch → 已有 (iceberg-arrow)
        int numCols = currentBatch.numCols();       // 已有 (iceberg-arrow)

        releaseExports(); // 已有 (本类私有方法, 调用 ArrowArray.close / ArrowSchema.close)

        // ArrowArray, ArrowSchema → ※ 需要引入 (arrow-c-data)
        exportedArrays = new ArrowArray[numCols];
        exportedSchemas = new ArrowSchema[numCols];

        for (int i = 0; i < numCols; i++) {
            ColumnVector col = currentBatch.column(i);   // 已有 (iceberg-arrow)
            FieldVector vector = col.getFieldVector();   // 已有 (arrow-vector)

            // 以下 4 行全部来自 arrow-c-data (※ 需要引入)
            exportedArrays[i] = ArrowArray.allocateNew(allocator);
            exportedSchemas[i] = ArrowSchema.allocateNew(allocator);
            Data.exportVector(allocator, vector, null,
                              exportedArrays[i], exportedSchemas[i]);
        }

        return true;
    }

    /** 当前批次中的列数 */
    public int numColumns() {
        // ArrowArray → ※ 需要引入 (arrow-c-data)
        return exportedArrays != null ? exportedArrays.length : 0;
    }

    /** 当前批次中的行数 */
    public int numRows() {
        // ColumnarBatch.numRows() → 已有 (iceberg-arrow)
        return currentBatch != null ? currentBatch.numRows() : 0;
    }

    /** 获取第 col 列的 ArrowArray 原生指针（C/C++ 侧转换为 ArrowArray*） */
    public long getArrowArrayPointer(int col) {
        // ArrowArray.memoryAddress() → ※ 需要引入 (arrow-c-data)
        // 返回的是堆外内存地址, C 侧强转为 (ArrowArray*)
        return exportedArrays[col].memoryAddress();
    }

    /** 获取第 col 列的 ArrowSchema 原生指针（C/C++ 侧转换为 ArrowSchema*） */
    public long getArrowSchemaPointer(int col) {
        // ArrowSchema.memoryAddress() → ※ 需要引入 (arrow-c-data)
        return exportedSchemas[col].memoryAddress();
    }

    /** 释放当前批次的导出资源（C/C++ 侧完成处理后调用） */
    public void releaseBatch() {
        releaseExports();
        currentBatch = null;  // ColumnarBatch → 已有
    }

    private void releaseExports() {
        // ArrowArray, ArrowSchema → ※ 需要引入 (arrow-c-data)
        if (exportedArrays != null) {
            for (ArrowArray arr : exportedArrays) {
                if (arr != null) arr.close();
            }
            exportedArrays = null;
        }
        if (exportedSchemas != null) {
            for (ArrowSchema sch : exportedSchemas) {
                if (sch != null) sch.close();
            }
            exportedSchemas = null;
        }
    }

    @Override
    public void close() throws IOException {
        releaseBatch();
        if (iterator != null) {
            iterator.close();  // 已有 (iceberg-core)
        }
        allocator.close();     // 已有 (arrow-vector)
    }
}
```

### NativeIcebergReader.java

JNI 入口类，C/C++ 通过 JNI 调用此类的方法。

```java
package org.apache.iceberg.arrow.bridge;

public class NativeIcebergReader {

    static {
        System.loadLibrary("iceberg_native_bridge");
    }

    private IcebergArrowBridge bridge;

    /**
     * 打开 Iceberg 表。
     * @param configJson JSON 配置字符串，包含 catalogType, catalogProps, tableId, columns, filter
     * @return 0 成功, -1 失败
     */
    public int openTable(String configJson) {
        try {
            TableConfig config = TableConfig.fromJson(configJson);
            bridge = new IcebergArrowBridge();
            bridge.openTable(
                config.catalogType,
                config.catalogProps,
                config.tableId,
                config.columns,
                config.filter
            );
            return 0;
        } catch (Exception e) {
            e.printStackTrace();
            return -1;
        }
    }

    /**
     * 读取下一批数据。
     * @param arrayPtrs  输出参数，将被填入 ArrowArray* 指针值
     * @param schemaPtrs 输出参数，将被填入 ArrowSchema* 指针值
     * @return 行数，0 表示无更多数据, -1 表示错误
     */
    public int readNextBatch(long[] arrayPtrs, long[] schemaPtrs) {
        try {
            if (!bridge.readNextBatch()) {
                return 0;
            }
            int n = bridge.numColumns();
            for (int i = 0; i < n; i++) {
                arrayPtrs[i] = bridge.getArrowArrayPointer(i);
                schemaPtrs[i] = bridge.getArrowSchemaPointer(i);
            }
            return bridge.numRows();
        } catch (Exception e) {
            e.printStackTrace();
            return -1;
        }
    }

    /** 释放当前批次 */
    public void releaseBatch() {
        if (bridge != null) bridge.releaseBatch();
    }

    /** 关闭读取器 */
    public void close() {
        if (bridge != null) {
            try { bridge.close(); } catch (Exception e) { e.printStackTrace(); }
        }
    }
}
```

### TableConfig.java

简单的 JSON 配置解析辅助类。

```java
package org.apache.iceberg.arrow.bridge;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;

public class TableConfig {
    public String catalogType;
    public Map<String, String> catalogProps;
    public String tableId;
    public String[] columns;
    public String filter;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static TableConfig fromJson(String json) throws Exception {
        return MAPPER.readValue(json, TableConfig.class);
    }
}
```

## C/C++ 侧实现

```cpp
// iceberg_native_bridge.cpp

#include <jni.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <memory>
#include <string>
#include <vector>

class IcebergArrowReader {
private:
    JavaVM* jvm_ = nullptr;
    JNIEnv* env_ = nullptr;
    jobject reader_obj_ = nullptr;

    jclass reader_cls_ = nullptr;
    jmethodID open_method_ = nullptr;
    jmethodID read_method_ = nullptr;
    jmethodID release_method_ = nullptr;
    jmethodID close_method_ = nullptr;

public:
    /**
     * 初始化 JVM 并创建 Iceberg 读取器实例。
     * @param classpath Iceberg 及其依赖 jar 包的路径
     * @return 0 成功, 非 0 失败
     */
    int init(const std::string& classpath) {
        std::string cp = "-Djava.class.path=" + classpath + "/*";
        JavaVMOption options[1];
        options[0].optionString = const_cast<char*>(cp.c_str());

        JavaVMInitArgs vm_args;
        vm_args.version = JNI_VERSION_10;
        vm_args.nOptions = 1;
        vm_args.options = options;
        vm_args.ignoreUnrecognized = JNI_FALSE;

        jint rc = JNI_CreateJavaVM(&jvm_, (void**)&env_, &vm_args);
        if (rc != JNI_OK) return -1;

        reader_cls_ = env_->FindClass(
            "org/apache/iceberg/arrow/bridge/NativeIcebergReader");
        if (reader_cls_ == nullptr) return -2;

        open_method_    = env_->GetMethodID(reader_cls_, "openTable", "(Ljava/lang/String;)I");
        read_method_    = env_->GetMethodID(reader_cls_, "readNextBatch", "([J[J)I");
        release_method_ = env_->GetMethodID(reader_cls_, "releaseBatch", "()V");
        close_method_   = env_->GetMethodID(reader_cls_, "close", "()V");

        jmethodID ctor = env_->GetMethodID(reader_cls_, "<init>", "()V");
        reader_obj_ = env_->NewObject(reader_cls_, ctor);
        reader_obj_ = env_->NewGlobalRef(reader_obj_); // 防止 GC

        return 0;
    }

    /**
     * 打开 Iceberg 表。
     * @param config_json 配置 JSON:
     *   {
     *     "catalogType": "hadoop",
     *     "catalogProps": {"warehouse": "/data/iceberg"},
     *     "tableId": "db.table_name",
     *     "columns": ["col1", "col2"],
     *     "filter": "col1 > 100"
     *   }
     * @return 0 成功
     */
    int openTable(const std::string& config_json) {
        jstring jConfig = env_->NewStringUTF(config_json.c_str());
        jint rc = env_->CallIntMethod(reader_obj_, open_method_, jConfig);
        env_->DeleteLocalRef(jConfig);
        return rc;
    }

    /**
     * 读取下一批数据并返回 Arrow RecordBatch。
     * @return RecordBatch 智能指针，nullptr 表示无更多数据
     */
    std::shared_ptr<arrow::RecordBatch> readNextBatch() {
        int max_cols = 256;

        jlongArray array_ptrs  = env_->NewLongArray(max_cols);
        jlongArray schema_ptrs = env_->NewLongArray(max_cols);

        jint num_rows = env_->CallIntMethod(reader_obj_, read_method_,
                                            array_ptrs, schema_ptrs);
        if (num_rows <= 0) {
            env_->DeleteLocalRef(array_ptrs);
            env_->DeleteLocalRef(schema_ptrs);
            return nullptr;
        }

        jlong* array_vals  = env_->GetLongArrayElements(array_ptrs, nullptr);
        jlong* schema_vals = env_->GetLongArrayElements(schema_ptrs, nullptr);

        int actual_cols = 0;
        for (int i = 0; i < max_cols; i++) {
            if (array_vals[i] == 0) break;
            actual_cols++;
        }

        std::vector<std::shared_ptr<arrow::Array>> arrays;
        std::vector<std::shared_ptr<arrow::Field>> fields;

        for (int i = 0; i < actual_cols; i++) {
            auto* c_array  = reinterpret_cast<ArrowArray*>(array_vals[i]);
            auto* c_schema = reinterpret_cast<ArrowSchema*>(schema_vals[i]);

            auto type_result = arrow::ImportType(c_schema);
            if (!type_result.ok()) continue;

            auto arr_result = arrow::ImportArray(c_array, *type_result);
            if (!arr_result.ok()) continue;

            fields.push_back(arrow::field(
                "col_" + std::to_string(i), *type_result));
            arrays.push_back(*arr_result);
        }

        env_->ReleaseLongArrayElements(array_ptrs, array_vals, JNI_ABORT);
        env_->ReleaseLongArrayElements(schema_ptrs, schema_vals, JNI_ABORT);
        env_->DeleteLocalRef(array_ptrs);
        env_->DeleteLocalRef(schema_ptrs);

        // 释放 Java 侧的批次引用
        env_->CallVoidMethod(reader_obj_, release_method_);

        auto schema = arrow::schema(fields);
        return arrow::RecordBatch::Make(schema, num_rows, arrays);
    }

    /** 关闭读取器和 JVM */
    void close() {
        if (reader_obj_ != nullptr) {
            env_->CallVoidMethod(reader_obj_, close_method_);
            env_->DeleteGlobalRef(reader_obj_);
            reader_obj_ = nullptr;
        }
        if (jvm_ != nullptr) {
            jvm_->DestroyJavaVM();
            jvm_ = nullptr;
        }
    }

    ~IcebergArrowReader() { close(); }
};
```

### 使用示例

```cpp
int main() {
    IcebergArrowReader reader;

    // 1. 初始化 JVM (classpath 指向 Iceberg 及依赖 jars)
    reader.init("/path/to/iceberg-libs");

    // 2. 打开表
    reader.openTable(R"({
        "catalogType": "hadoop",
        "catalogProps": {"warehouse": "/data/iceberg"},
        "tableId": "db.sensor_data",
        "columns": ["timestamp", "sensor_id", "value"],
        "filter": "timestamp > '2024-01-01'"
    })");

    // 3. 逐批读取
    while (auto batch = reader.readNextBatch()) {
        printf("Read %lld rows, %d columns\n",
               batch->num_rows(), batch->num_columns());

        // batch 是完全标准的 Arrow C++ RecordBatch
        auto col_timestamp = std::static_pointer_cast<arrow::TimestampArray>(
            batch->column(0));
        auto col_sensor_id = std::static_pointer_cast<arrow::Int64Array>(
            batch->column(1));
        auto col_value = std::static_pointer_cast<arrow::DoubleArray>(
            batch->column(2));

        for (int64_t r = 0; r < batch->num_rows(); r++) {
            if (!col_value->IsNull(r)) {
                double v = col_value->Value(r);
                // 业务处理...
            }
        }
    }

    // 4. 清理
    reader.close();
    return 0;
}
```

## 调用时序图

```
C/C++ 进程                                    Java 进程 (JVM)
═══════════                                  ════════════════

  │  init()                                       │
  ├── JNI: JNI_CreateJavaVM() ────────────────────┤ 启动 JVM
  ├── JNI: FindClass(NativeIcebergReader) ────────┤ 加载类
  ├── JNI: NewObject() ───────────────────────────┤ 创建 NativeIcebergReader 实例
  │                                                │
  │  openTable(json)                               │
  ├── JNI: CallIntMethod(openTable) ──────────────┤
  │   (json 字符串传入 Java)                       ├─ 解析 JSON 配置
  │                                                ├─ CatalogUtil.buildIcebergCatalog()
  │                                                ├─ catalog.loadTable()
  │   (返回 0 / -1) ←────────────────────────────┤
  │                                                │
  ════════════  每批数据循环  ═══════════════════
  │                                                │
  │  readNextBatch()                               │
  │  ├─ C 侧先分配空的 long[] 用于接收指针         │
  │  ├── JNI: CallIntMethod(readNextBatch) ────────┤
  │  │   (传入空的 arrayPtrs[], schemaPtrs[])       │
  │  │                                              ├─ iterator.next() → ColumnarBatch
  │  │                                              ├─ for each column:
  │  │                                              │    Data.exportVector(
  │  │                                              │      FieldVector,
  │  │                                              │      ArrowArray,    ← 写入 C 结构体
  │  │                                              │      ArrowSchema)    ← 写入 C 结构体
  │  │                                              │    到堆外内存 (off-heap)
  │  │                                              ├─ arrayPtrs[i] =
  │  │                                              │    exportedArrays[i].memoryAddress()
  │  │                                              │    ↑ 拿到 C 结构体的原生指针
  │  │                                              ├─ schemaPtrs[i] =
  │  │                                              │    exportedSchemas[i].memoryAddress()
  │  │   (arrayPtrs/schemaPtrs 已填入指针值) ←─────┤
  │  │   (返回行数)                                 │
  │  │                                              │
  │  ├─ 从 long[] 中读取指针:                       │  ← 这步在 C/C++ 侧
  │  │   ArrowArray*  arr = (ArrowArray*)arrayPtrs[i]
  │  │   ArrowSchema* sch = (ArrowSchema*)schemaPtrs[i]
  │  │                                              │
  │  ├─ arrow::ImportType(sch)    → Arrow Type      │  ← 这步在 C/C++ 侧
  │  ├─ arrow::ImportArray(arr)   → Arrow Array     │  ← 这步在 C/C++ 侧
  │  ├─ arrow::RecordBatch::Make(schema, rows, arrs)│  ← 这步在 C/C++ 侧
  │  │                                              │
  │  ├─ 用户拿到 arrow::RecordBatch, 在 C++ 中处理  │
  │  │                                              │
  │  │  releaseBatch()                              │
  │  ├── JNI: CallVoidMethod(releaseBatch) ─────────┤
  │  │                                              ├─ ArrowArray.close()
  │  │                                              ├─ ArrowSchema.close()
  │  │                                              │   (释放导出引用，C++ 侧仍持有)
  │  │                                              │
  │  │  ... 循环 readNextBatch → releaseBatch ...   │
  │                                                │
  ═══════════════════════════════════════════════════
  │                                                │
  │  close()                                        │
  ├── JNI: CallVoidMethod(close) ──────────────────┤
  │                                                ├─ iterator.close()
  │                                                ├─ allocator.close()
  ├── JNI: DestroyJavaVM() ────────────────────────┤ 关闭 JVM
```

## 限制与注意事项

| 限制 | 详细说明 | 替代方案 |
|------|----------|----------|
| **仅 Parquet 格式** | `VectorizedTableScanIterable` 只支持 Parquet | ORC, Avro 走行式读取回退 |
| **不支持 delete file** | 表有 delete file 时会报错 | 提前做 Merge-on-Read 合并 |
| **不支持复杂类型** | struct, list, map 不被向量化路径支持 | 走 `CloseableIterable<Record>` 行式读取 |
| **单列最多 256** | `readNextBatch` 中预分配 256 列的指针数组 | 可扩展为动态列数查询 |
| **JNI 线程绑定** | `JNIEnv*` 绑定线程，多线程需 `AttachCurrentThread` | 每个线程独立 attach/detach |
| **内存所有权** | `exportVector` 后 C 侧接盘所有权，`ImportArray` 后需要 `releaseBatch` 清理 Java 侧引用 | 严格遵循生命期管理 |

### 内存生命周期详解

```
Java RootAllocator (持有 Arrow 内存)
  │
  ├─ FieldVector (Java 侧创建，内存由 Allocator 管理)
  │     │
  │     └─ Data.exportVector()
  │           │
  │           ├─ ArrowArray  (C 结构体，持有引用计数)
  │           └─ ArrowSchema (C 结构体)
  │
  │  C 侧调用 arrow::ImportArray() 后:
  │   ├─ Arrow C++ Array 接管引用 → 内存被共享
  │   └─ Java 侧 releaseBatch() → 释放 Export 引用
  │                                  (但 C++ 持有的引用不会被释放)
  │
  │  C++ 侧 Arrow Array 析构 → 释放引用计数
  └─ Java 侧 GC → Allocator 关闭 → 最终内存释放
```

### 向量化读取不适用时的回退：行式读取

当无法使用向量化路径时（复杂类型、存在 delete file、非 Parquet 格式），回退到行式读取：

```java
// 行式读取回退方案 — 非 Arrow 格式
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;

public CloseableIterable<Record> readRowBased(Table table, TableScan scan) {
    // 使用 Iceberg 的 Generic reader (非向量化)
    return CloseableIterable.transform(
        CloseableIterable.flatMap(
            scan.planFiles(),
            file -> {
                // 遍历每个 data file，用行式读取器
                // 返回 CloseableIterable<Record>
            }
        )
    );
}
```

## 依赖完整清单

### Java (Gradle)

```groovy
// iceberg-arrow 模块需要:
implementation(project(':iceberg-api'))
implementation(project(':iceberg-core'))
implementation(project(':iceberg-parquet'))
implementation("org.apache.arrow:arrow-vector:15.0.2")
implementation("org.apache.arrow:arrow-c-data:15.0.2")         // 新增
implementation("org.apache.arrow:arrow-memory-netty:15.0.2")

// 如果使用 Hive / REST catalog:
implementation(project(':iceberg-hive-metastore'))
implementation(project(':iceberg-aws'))
```

### C/C++

```
libarrow.so       (Arrow C++ 库，>=15.0.0，建议与 Java 侧版本匹配)
libarrow_dataset.so (可选，如需使用 Dataset API)
libjvm.so          (JDK 自带)
```

## 文件位置

本方案涉及的 Java 文件应添加到 `arrow/src/main/java/org/apache/iceberg/arrow/bridge/` 包下：

```
arrow/src/main/java/org/apache/iceberg/arrow/bridge/
    IcebergArrowBridge.java     # 核心桥梁类
    NativeIcebergReader.java    # JNI 入口类
    TableConfig.java            # 配置解析辅助类
```

## 最小化验证方案

验证分为两步：**第一步纯 Java 验证**（最快，不涉及 JNI 和 C 编译），**第二步端到端验证**（完整 C→JNI→Java 链路）。

### 第一步：纯 Java 验证（验证 arrow-c-data 依赖 + export/import 往返）

这一步只需 JVM + Gradle，验证 Core 链路：Iceberg 读取 → Arrow 向量 → `Data.exportVector` 导出 → `Data.importVector` 导入回来。

**1. 准备工作：创建测试用的 Iceberg 表（Parquet 格式）**

```bash
# 用 Spark 或 Iceberg Java API 创建一个简单测试表
# 确保是 Parquet 格式，无 delete file，列类型为简单类型（int, long, string 等）
```

或者直接在 Java 测试中创建临时表。

**2. 添加测试依赖并写单元测试**

在 `arrow/build.gradle` 的 `testImplementation` 中加 `arrow-c-data`（和上面 implementation 同样的坐标）。

测试文件位置：`arrow/src/test/java/org/apache/iceberg/arrow/bridge/IcebergArrowBridgeTest.java`

```java
package org.apache.iceberg.arrow.bridge;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.iceberg.*;
import org.apache.iceberg.arrow.vectorized.ColumnVector;
import org.apache.iceberg.arrow.vectorized.ColumnarBatch;
import org.apache.iceberg.arrow.vectorized.VectorizedTableScanIterable;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.*;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.io.File;
import java.nio.file.Path;
import java.util.*;

public class IcebergArrowBridgeTest {

    @TempDir
    Path tempDir;

    /**
     * 最小验证：创建 Parquet 表 → 向量化读取 → exportVector → importVector 往返
     */
    @Test
    public void testExportImportRoundTrip() throws Exception {
        // ---- 1. 创建临时 Iceberg 表 (Parquet, 无 delete file) ----
        File warehouse = tempDir.toFile();
        Map<String, String> props = Map.of("warehouse", warehouse.getAbsolutePath());
        Catalog catalog = CatalogUtil.buildIcebergCatalog("hadoop", props, null);
        catalog.createNamespace(org.apache.iceberg.catalog.Namespace.of("test"));

        Schema schema = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
        Table table = catalog.createTable(
            TableIdentifier.of("test", "roundtrip"), schema);

        // 写 3 行测试数据
        List<Record> records = List.of(
            GenericRecord.create(schema).copy(Map.of("id", 1, "name", "alice")),
            GenericRecord.create(schema).copy(Map.of("id", 2, "name", "bob")),
            GenericRecord.create(schema).copy(Map.of("id", 3, "name", "carol")));
        writeParquet(table, schema, records);

        // ---- 2. 向量化读取 ----
        VectorizedTableScanIterable iterable =
            new VectorizedTableScanIterable(table.newScan());
        ColumnarBatch batch = iterable.iterator().next();

        // 验证读到 3 行
        assertThat(batch.numRows()).isEqualTo(3);
        assertThat(batch.numCols()).isEqualTo(2);

        // ---- 3. 对每列执行 exportVector + importVector 往返 ----
        try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
            for (int i = 0; i < batch.numCols(); i++) {
                ColumnVector col = batch.column(i);
                FieldVector original = col.getFieldVector();

                // 导出到 C 结构体
                ArrowArray cArray = ArrowArray.allocateNew(allocator);
                ArrowSchema cSchema = ArrowSchema.allocateNew(allocator);
                Data.exportVector(allocator, original, null, cArray, cSchema);

                // 验证导出后的指针非空
                assertThat(cArray.memoryAddress()).isNotZero();
                assertThat(cSchema.memoryAddress()).isNotZero();

                // 从 C 结构体导入回来
                FieldVector imported = Data.importVector(allocator, cArray, cSchema);

                // 验证往返后数据一致
                assertThat(imported.getValueCount())
                    .isEqualTo(original.getValueCount());
                // 对于 IntVector 额外验证值
                if (imported instanceof IntVector) {
                    IntVector origInt = (IntVector) original;
                    IntVector impInt = (IntVector) imported;
                    for (int r = 0; r < imported.getValueCount(); r++) {
                        assertThat(impInt.get(r)).isEqualTo(origInt.get(r));
                    }
                }

                // 清理
                imported.close();
                cArray.close();
                cSchema.close();
            }
        }

        iterable.close();
        catalog.close();
    }

    private void writeParquet(Table table, Schema schema, List<Record> records) throws Exception {
        // 用 GenericParquetWriter 写 Parquet 文件
        OutputFile outputFile = table.io().newOutputFile(
            table.location() + "/data/test.parquet");
        Parquet.write(outputFile)
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::buildWriter)
            .overwrite()
            .write(records);
        table.refresh(); // 刷新元数据让表看到新文件
    }
}
```

**3. 运行测试**

```bash
cd arrow/
../gradlew test --tests IcebergArrowBridgeTest.testExportImportRoundTrip
```

**这一步通过即证明：`arrow-c-data` 依赖正确引入，`Data.exportVector` / `Data.importVector` 链路打通。**

---

### 第二步：端到端验证（C → JNI → Java）

在上一步通过后，加入 JNI 和 C 编译链路。

**1. 编译 `NativeIcebergReader` 并生成 JNI 头文件**

```bash
cd arrow/src/main/java
javac -d /tmp/bridge-classes \
    org/apache/iceberg/arrow/bridge/NativeIcebergReader.java

# 生成 JNI 头文件
javac -h /tmp/bridge-jni-headers \
    -d /tmp/bridge-classes \
    org/apache/iceberg/arrow/bridge/NativeIcebergReader.java
```

**2. 编写最小 C 验证程序** `test_bridge_minimal.cpp`

```cpp
#include <jni.h>
#include <arrow/c/bridge.h>
#include <arrow/api.h>
#include <cstdio>
#include <cstdlib>
#include <string>

int main(int argc, char** argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <classpath>\n", argv[0]);
        return 1;
    }

    // 1. 启动 JVM
    std::string cp = std::string("-Djava.class.path=") + argv[1];
    JavaVMOption options[1];
    options[0].optionString = const_cast<char*>(cp.c_str());

    JavaVMInitArgs vm_args;
    vm_args.version = JNI_VERSION_10;
    vm_args.nOptions = 1;
    vm_args.options = options;
    vm_args.ignoreUnrecognized = JNI_FALSE;

    JavaVM* jvm;
    JNIEnv* env;
    if (JNI_CreateJavaVM(&jvm, (void**)&env, &vm_args) != JNI_OK) {
        fprintf(stderr, "FAIL: Cannot create JVM\n");
        return 1;
    }

    // 2. 创建 Java 读取器实例
    jclass cls = env->FindClass(
        "org/apache/iceberg/arrow/bridge/NativeIcebergReader");
    if (cls == nullptr) {
        fprintf(stderr, "FAIL: Cannot find NativeIcebergReader class\n");
        return 1;
    }

    jmethodID ctor = env->GetMethodID(cls, "<init>", "()V");
    jobject reader = env->NewObject(cls, ctor);

    // 3. 打开 Iceberg 表
    jmethodID openMethod = env->GetMethodID(cls, "openTable",
        "(Ljava/lang/String;)I");
    const char* configJson = R"({"catalogType":"hadoop",)"
        R"("catalogProps":{"warehouse":"/tmp/test-warehouse"},)"
        R"("tableId":"test.roundtrip","columns":["id","name"],)"
        R"("filter":""})";
    jstring jConfig = env->NewStringUTF(configJson);
    int rc = env->CallIntMethod(reader, openMethod, jConfig);
    if (rc != 0) {
        fprintf(stderr, "FAIL: openTable returned %d\n", rc);
        return 1;
    }
    printf("PASS: openTable\n");

    // 4. 读取一批数据
    jmethodID readMethod = env->GetMethodID(cls, "readNextBatch", "([J[J)I");
    int maxCols = 16;
    jlongArray arrayPtrs  = env->NewLongArray(maxCols);
    jlongArray schemaPtrs = env->NewLongArray(maxCols);

    int numRows = env->CallIntMethod(reader, readMethod, arrayPtrs, schemaPtrs);
    if (numRows <= 0) {
        fprintf(stderr, "FAIL: readNextBatch returned %d\n", numRows);
        return 1;
    }
    printf("PASS: readNextBatch, rows=%d\n", numRows);

    // 5. 获取指针并调用 Arrow C Data Interface 导入
    jlong* arrayVals  = env->GetLongArrayElements(arrayPtrs, nullptr);
    jlong* schemaVals = env->GetLongArrayElements(schemaPtrs, nullptr);

    int actualCols = 0;
    for (int i = 0; i < maxCols; i++) {
        if (arrayVals[i] == 0) break;
        actualCols++;
    }
    printf("   columns=%d\n", actualCols);

    std::vector<std::shared_ptr<arrow::Array>> arrays;
    bool importOk = true;
    for (int i = 0; i < actualCols; i++) {
        auto* cArray  = reinterpret_cast<ArrowArray*>(arrayVals[i]);
        auto* cSchema = reinterpret_cast<ArrowSchema*>(schemaVals[i]);

        auto typeResult = arrow::ImportType(cSchema);
        if (!typeResult.ok()) {
            fprintf(stderr, "FAIL: ImportType col %d: %s\n", i,
                    typeResult.status().ToString().c_str());
            importOk = false;
            break;
        }

        auto arrResult = arrow::ImportArray(cArray, *typeResult);
        if (!arrResult.ok()) {
            fprintf(stderr, "FAIL: ImportArray col %d: %s\n", i,
                    arrResult.status().ToString().c_str());
            importOk = false;
            break;
        }
        arrays.push_back(*arrResult);
    }

    if (importOk) {
        printf("PASS: Arrow C Data Interface import (%d columns)\n",
               actualCols);
        // 打印第一列前 3 行验证
        auto col0 = std::static_pointer_cast<arrow::Int32Array>(arrays[0]);
        printf("   col0 (id) first 3 rows: %d, %d, %d\n",
               col0->Value(0), col0->Value(1), col0->Value(2));
    }

    env->ReleaseLongArrayElements(arrayPtrs, arrayVals, JNI_ABORT);
    env->ReleaseLongArrayElements(schemaPtrs, schemaVals, JNI_ABORT);

    // 6. 释放
    jmethodID releaseMethod = env->GetMethodID(cls, "releaseBatch", "()V");
    env->CallVoidMethod(reader, releaseMethod);

    jmethodID closeMethod = env->GetMethodID(cls, "close", "()V");
    env->CallVoidMethod(reader, closeMethod);

    jvm->DestroyJavaVM();

    printf("ALL PASSED\n");
    return 0;
}
```

**3. 编译并运行**

```bash
g++ -std=c++17 -o test_bridge_minimal test_bridge_minimal.cpp \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -I${ARROW_HOME}/include \
    -L${ARROW_HOME}/lib -larrow \
    -L${JAVA_HOME}/lib/server -ljvm \
    -Wl,-rpath,${ARROW_HOME}/lib:${JAVA_HOME}/lib/server

# 准备测试表（复用第一步的临时表或手动创建）
# classpath 需包含：iceberg-arrow.jar 及其所有传递依赖
./test_bridge_minimal "/path/to/jars/*"
```

**如果输出 `ALL PASSED`，证明端到端链路：C → JNI → Iceberg Java SDK → Arrow C Data Interface → C 全部打通。**

---

### 验证检查清单

| 步骤 | 做什么 | 通过标准 |
|------|--------|----------|
| 第一步 | 跑 `IcebergArrowBridgeTest.testExportImportRoundTrip` | 测试通过，3 行数据往返不变 |
| 第二步-1 | `JNI_CreateJavaVM` 启动 JVM | 返回 JNI_OK |
| 第二步-2 | `openTable` 打开 Iceberg 表 | 返回 0 |
| 第二步-3 | `readNextBatch` 读取一批 | 返回行数 > 0 |
| 第二步-4 | 指针非空 | `arrayVals[i] != 0` |
| 第二步-5 | `arrow::ImportType` / `arrow::ImportArray` | 返回 ok |
| 第二步-6 | 验证数据值 | 第一列值与原始数据一致 |

---

## 第一步验证结果（实际执行）

**日期**：2026-06-01
**分支**：main
**Gradle 版本**：8.14.5

### 代码变更清单

| 文件 | 操作 | 说明 |
|------|------|------|
| `gradle/libs.versions.toml` | 新增 1 行 | 添加 `arrow-c-data` 库声明 |
| `build.gradle` (iceberg-arrow) | 新增 1 行 | 添加 `implementation(libs.arrow.c.data)` |
| `arrow/src/main/java/.../bridge/IcebergArrowBridge.java` | 新建 | 核心桥接类 |
| `arrow/src/test/java/.../bridge/IcebergArrowBridgeTest.java` | 新建 | 两种验证测试 |

### 测试执行

```bash
./gradlew :iceberg-arrow:test --tests "IcebergArrowBridgeTest"
```

### 测试结果

```
IcebergArrowBridgeTest > testBridgeReadAndExport() PASSED
IcebergArrowBridgeTest > testExportImportRoundTrip() PASSED
IcebergArrowBridgeTest > testDeleteFileBehavior() PASSED

BUILD SUCCESSFUL in 26s
```

### 三个测试验证的内容

**testBridgeReadAndExport** — 验证 `IcebergArrowBridge` 完整链路：
1. 创建 Hadoop Iceberg 表（schema: id:int, name:string），写入 3 行 Parquet 数据
2. `bridge.openTable()` → `VectorizedTableScanIterable` 读取
3. `bridge.readNextBatch()` → `Data.exportVector()` 导出每列
4. 验证导出的 `ArrowArray.memoryAddress()` 和 `ArrowSchema.memoryAddress()` 非零
5. `bridge.releaseBatch()` → `bridge.close()` 正常关闭无泄漏

**testExportImportRoundTrip** — 验证 export/import 往返数据正确性：
1. 同上创建表和读取
2. 直接从 `ColumnarBatch` 取 `FieldVector`
3. `Data.exportVector()` 导出 → `Data.importVector()` 导入回来
4. 逐行验证 IntVector（id 列）和 VarCharVector（name 列）往返后值不变

**testDeleteFileBehavior** — 验证删除后的读取行为：
1. 创建 format v2 表，写入 3 行 Parquet 数据
2. 通过 `RowDelta.addDeletes()` 往元数据中添加一个 position delete file（模拟删除操作）
3. 尝试向量化读取 → 抛出 `UnsupportedOperationException: Cannot read files that require applying delete files`
4. 检查扫描任务 → 确认 delete file 存在，说明 Iceberg 是标记删除而非物理删除
5. 结论：向量化 Arrow 路径不支持 delete file（这是该路径的已知限制，不是 Iceberg 的限制）。Iceberg 的标准行式读取（Spark/Flink/Trino）完全支持，会自动应用 delete file；也可以通过 Compaction 合并 delete file 后再用向量化路径

### 关键踩坑记录

| 问题 | 原因 | 解决方案 |
|------|------|----------|
| Gradle 8.2 无法处理 jackson-core-2.21.1 | ASM 不支持 Java 21 字节码 | 项目需 Gradle 8.3+，升级至 8.14.5 |
| `Data.importVector` 参数数量不对 | Arrow 15.0.2 的 API 签名是 4 参数 | 第 4 参数传 `null` (CDataDictionaryProvider) |
| `HadoopTables.create()` 签名不匹配 | 缺少 PartitionSpec 和 SortOrder | 补 `PartitionSpec.unpartitioned()` 和 `SortOrder.unsorted()` |
| Bridge 关闭时报内存泄漏 | Bridge 私自创建 RootAllocator 并关闭 | 改用 `ArrowAllocation.rootAllocator()` 共享单例，不关闭 |
| `NativeIcebergReader` 编译报缺少 hadoop-common | `HadoopTables` 需要 `Configurable` 接口 | 添加 `compileOnly(libs.hadoop3.common)` |
| JNI 启动 JVM 后 Arrow 报 MemoryUtil 错误 | Java 17+ 模块系统限制 DirectByteBuffer 访问 | JVM 参数加 `--add-opens=java.base/java.nio=ALL-UNNAMED` |
| `buildIcebergCatalog` 默认用 HiveCatalog | 未在 catalogProps 中指定 `type` | 直接使用 `HadoopTables.load()` 绕过 CatalogUtil |

---

## 第二步验证结果（实际执行）

**日期**：2026-06-01
**分支**：feature/arrow-c-data-bridge

### 代码变更清单（第二步新增）

| 文件 | 操作 | 说明 |
|------|------|------|
| `arrow/src/main/java/.../bridge/NativeIcebergReader.java` | 新建 | JNI 入口类, C 侧通过 JNI 调用 |
| `build.gradle` (iceberg-arrow) | 新增 1 行 | 添加 `compileOnly(libs.hadoop3.common)` |
| `arrow/src/test/native/test_bridge_minimal.c` | 新建 | C 端到端测试程序 |
| `arrow/src/test/native/org_apache_iceberg_arrow_bridge_NativeIcebergReader.h` | 新建 | JNI 头文件 |
| `arrow/src/test/native/SetupTestTable.java` | 新建 | 测试表创建辅助 |
| `arrow/src/test/native/README.md` | 新建 | 编译运行说明 |

### 测试执行

```bash
# 1. 编译 C 测试
gcc -o test_bridge_minimal test_bridge_minimal.c \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    -Wl,-rpath,${JAVA_HOME}/lib/server

# 2. 创建测试表
java -cp <full-classpath> SetupTestTable /tmp/iceberg-e2e-warehouse

# 3. 运行 C 测试
./test_bridge_minimal <classpath> '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

### 测试结果

```
========================================
Iceberg Arrow C Data Interface 端到端测试
========================================

--- Step 1: 启动 JVM ---
PASS: JVM created

--- Step 2: 创建 NativeIcebergReader ---
PASS: NativeIcebergReader instance created

--- Step 3: 打开 Iceberg 表 ---
PASS: openTable (rc=0)

--- Step 4: 读取数据 ---
PASS: readNextBatch -> 3 rows

--- Step 5: 验证 Arrow C Data Interface 结构体 ---
   列数: 2

   --- 列 [0] ---
   ArrowArray*:  0x0000766efe97c010 (valid: yes)
   ArrowSchema*: 0x0000766efe97c090 (valid: yes)
   ArrowArray.length:      3
   ArrowArray.null_count:  0
   ArrowArray.n_buffers:   2
   ArrowArray.n_children:  0
   ArrowSchema.format:     int32 (i)
   ArrowSchema.name:       id
   -> 结构体验证通过 ✓

   --- 列 [1] ---
   ArrowArray*:  0x0000766efe97c110 (valid: yes)
   ArrowSchema*: 0x0000766efe97c190 (valid: yes)
   ArrowArray.length:      3
   ArrowArray.null_count:  0
   ArrowArray.n_buffers:   3
   ArrowArray.n_children:  0
   ArrowSchema.format:     utf8 (u)
   ArrowSchema.name:       name
   -> 结构体验证通过 ✓

--- Step 6: 释放资源 ---
PASS: releaseBatch
PASS: close
PASS: JVM destroyed

========================================
ALL TESTS PASSED
========================================
```

### 验证链路总结

```
C 进程                              JVM 进程
══════                              ═══════
JNI_CreateJavaVM() ───────────────────→ 启动 JVM
FindClass(NativeIcebergReader) ────────→ 加载类
NewObject() ────────────────────────────→ 创建实例
CallIntMethod(openTable) ──────────────→ HadoopTables.load() → IcebergArrowBridge
CallIntMethod(readNextBatch) ──────────→ ArrowReader → Data.exportVector()
                                           ↓
   ← 返回 long[] (ArrowArray* / ArrowSchema* 指针) ←
强转为 struct ArrowArray* / ArrowSchema*
   ├─ length=3, null_count=0 ✓
   ├─ format="i" (int32)    ✓  ← 列 [0] id
   ├─ format="u" (utf8)     ✓  ← 列 [1] name
   └─ n_buffers 有效        ✓
CallVoidMethod(releaseBatch) ──────────→ 释放 ArrowArray/ArrowSchema
CallVoidMethod(close) ─────────────────→ 关闭读取器
DestroyJavaVM() ───────────────────────→ 关闭 JVM

ALL TESTS PASSED
```

### 关键注意

1. **当前 C 测试不依赖 libarrow.so** — Arrow C Data Interface 的结构体定义内嵌在 C 代码中。已验证指针和结构体字段完全正确，但要使用 `arrow::ImportArray()` 等 C++ API 仍需安装 Arrow C++
2. **JVM 启动参数** — Java 17+ 必须添加 `--add-opens=java.base/java.nio=ALL-UNNAMED` 等参数，否则 Arrow 的 MemoryUtil 初始化失败
3. **HadoopTables vs Catalog** — 使用 `HadoopTables.load(tablePath)` 直接加载表，避免 `CatalogUtil.buildIcebergCatalog` 的复杂配置
