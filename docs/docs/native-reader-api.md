# NativeIcebergReader API

## 方法总览

| 方法 | 输入 | 输出 | 说明 |
|------|------|------|------|
| `openTable` | JSON 配置字符串 | `int` (0=成功, -1=失败) | 打开表，自动选择读取路径 |
| `readNextBatch` | `long[1] arrowArrayPtr`, `long[1] arrowSchemaPtr` | `int` (行数, 0=EOF, -1=错误) | 读下一批，导出为 Arrow RecordBatch |
| `releaseBatch` | — | — | 释放当前批次导出资源 |
| `close` | — | — | 关闭读取器 |

## openTable

### 输入

JSON 字符串，支持三种加载模式。

**Catalog 模式 (推荐)**

```json
{
  "catalogType": "rest",
  "catalogProps": {
    "type": "rest",
    "uri": "https://catalog.mycompany.com/v1",
    "warehouse": "s3://my-bucket/warehouse"
  },
  "tableId": "db.table",
  "columns": ["id", "name"]
}
```

**直接路径模式**

```json
{
  "catalogProps": {
    "warehouse": "/data/iceberg"
  },
  "tableId": "db/table",
  "columns": ["id", "name"]
}
```

**Metadata 直读模式**

```json
{
  "metadataPath": "s3a://bucket/warehouse/db/table/metadata/00001-xxx.metadata.json",
  "catalogProps": {
    "fs.s3a.access.key": "...",
    "fs.s3a.endpoint": "..."
  }
}
```

### 输出

- `0`: 成功，已初始化扫描
- `-1`: 失败，检查 stderr 日志

### 自动路径选择

| 条件 | 读取路径 | 特性 |
|------|----------|------|
| 无 delete file | 向量化 Arrow (`VectorizedTableScanIterable`) | 零拷贝，高性能 |
| 有 delete file (MOR) | 行式 IcebergGenerics | 自动应用 delete 过滤 |

### 列裁剪

通过 `columns` 字段指定需要读取的列名数组。省略或设为 `null` 则读取全部列。

列裁剪在 Iceberg SDK 的 `TableScan.project(Schema)` 级别实现，会下推到 Parquet 读取器，只读取指定列的数据块，减少 I/O 和内存开销。

```json
{
  "columns": ["id", "name"]
}
```

省略 columns 字段 = 读取全部列：

```json
{
  "tableId": "db/table",
  "columns": ["id", "name", "timestamp", "value"]
}
```

### 谓词下推

通过 `filter` 字段传递 Iceberg 表达式（JSON 格式），通过 `ExpressionParser.fromJson()` 解析后传给 `TableScan.filter()`。

简单比较：

```json
{
  "filter": "{\"type\": \"gt\", \"term\": \"id\", \"value\": 10}"
}
```

支持的操作：

| 操作 | JSON type | 示例 |
|------|-----------|------|
| 等于 | `eq` | `{"type": "eq", "term": "name", "value": "alice"}` |
| 大于 | `gt` | `{"type": "gt", "term": "id", "value": 10}` |
| 大于等于 | `gt-eq` | `{"type": "gt-eq", "term": "id", "value": 10}` |
| 小于 | `lt` | `{"type": "lt", "term": "id", "value": 100}` |
| 小于等于 | `lt-eq` | `{"type": "lt-eq", "term": "id", "value": 100}` |
| 不等于 | `not-eq` | `{"type": "not-eq", "term": "id", "value": 0}` |
| 空判断 | `is-null` | `{"type": "is-null", "term": "name"}` |
| 非空 | `not-null` | `{"type": "not-null", "term": "name"}` |
| 逻辑与 | `and` | `{"type": "and", "left": ..., "right": ...}` |
| 逻辑或 | `or` | `{"type": "or", "left": ..., "right": ...}` |
| 逻辑非 | `not` | `{"type": "not", "child": ...}` |

组合示例：`id > 10 AND name IS NOT NULL`

```json
{
  "filter": "{\"type\": \"and\", \"left\": {\"type\": \"gt\", \"term\": \"id\", \"value\": 10}, \"right\": {\"type\": \"not-null\", \"term\": \"name\"}}"
}
```

**注意**：filter 字段与 MOR 的 delete 过滤是独立的。delete file 中的删除标记始终会被自动应用，无需在 filter 中额外处理。

谓词下推的效果：
- **manifest 过滤**：匹配 manifest 统计信息，跳过不符合的文件
- **Parquet 行组过滤**：下推到 Parquet reader，跳过不符合的行组

## readNextBatch

### 输入

| 参数 | 类型 | 说明 |
|------|------|------|
| `arrowArrayPtr` | `long[1]` | 输出参数，接收 `ArrowArray*` 指针（堆外内存地址） |
| `arrowSchemaPtr` | `long[1]` | 输出参数，接收 `ArrowSchema*` 指针 |

### 输出

- `>0`: 当前批次的行数
- `0`: 无更多数据（EOF）
- `-1`: 错误

`arrowArrayPtr[0]` 和 `arrowSchemaPtr[0]` 被填入 C 结构体的原生内存地址。
C/C++ 侧用 `arrow::ImportRecordBatch(ArrowArray*, ArrowSchema*)` 还原为 `arrow::RecordBatch`。

### 导出格式

整批数据导出为单个 `ArrowArray`（struct 类型），children 为各列数据。

```
ArrowArray (struct, length=N)
├── child[0]: id   (Int32, length=N)
├── child[1]: name (Utf8,  length=N)
└── ...
```

## releaseBatch

释放 `readNextBatch` 导出的 C 结构体（ArrowArray / ArrowSchema）。
必须在下一批 `readNextBatch` 调用前调用，否则堆外内存泄漏。

## close

关闭所有读取器资源（iterator / iterable）。
不关闭 Arrow RootAllocator（全局单例，在 JVM 关闭时释放）。

## JNI 签名

```java
public class NativeIcebergReader {
  public NativeIcebergReader();
  public int  openTable(String jsonConfig);
  public int  readNextBatch(long[] arrayPtr, long[] schemaPtr);
  public void releaseBatch();
  public void close();
}
```

### C/C++ JNI 调用示例

```cpp
JNIEnv* env = ...;
jobject reader = ...;

// 打开表
jstring config = env->NewStringUTF(json_str);
env->CallIntMethod(reader, openTable_method, config);

// 逐批读取
jlongArray arrPtr = env->NewLongArray(1);
jlongArray schPtr = env->NewLongArray(1);
int rows;
while ((rows = env->CallIntMethod(reader, readNextBatch_method, arrPtr, schPtr)) > 0) {
    jlong* arr = env->GetLongArrayElements(arrPtr, nullptr);
    jlong* sch = env->GetLongArrayElements(schPtr, nullptr);
    auto batch = arrow::ImportRecordBatch(
        reinterpret_cast<ArrowArray*>(arr[0]),
        reinterpret_cast<ArrowSchema*>(sch[0]));
    env->ReleaseLongArrayElements(arrPtr, arr, JNI_ABORT);
    env->ReleaseLongArrayElements(schPtr, sch, JNI_ABORT);
    // 处理 batch...
    env->CallVoidMethod(reader, releaseBatch_method);
}

// 关闭
env->CallVoidMethod(reader, close_method);
```

## 交付物

### Jar 位置

```
arrow/build/libs/iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar   (~780MB)
```

包含全部依赖（Iceberg SDK、Arrow、Hadoop、AWS SDK），开箱即用。

### 通过 JNI 调用（C++ 示例要点）

```cpp
JavaVM* jvm;
JNIEnv* env;

// 1. 启动 JVM（classpath 指向 fat jar）
std::string cp = "-Djava.class.path=" + jar_path + "/*";
// Java 17+ 需要 --add-opens
std::string opts = "--add-opens=java.base/java.nio=ALL-UNNAMED";
JavaVMOption options[] = {{const_cast<char*>(cp.c_str())},
                          {const_cast<char*>(opts.c_str())}};
JNI_CreateJavaVM(&jvm, (void**)&env, &vm_args);

// 2. 创建 NativeIcebergReader 实例
jclass cls = env->FindClass(
    "org/apache/iceberg/arrow/bridge/NativeIcebergReader");
jobject reader = env->NewObject(cls, env->GetMethodID(cls, "<init>", "()V"));

// 3. 打开表
jstring config = env->NewStringUTF(json_str);
env->CallIntMethod(reader, env->GetMethodID(cls, "openTable", "(Ljava/lang/String;)I"), config);

// 4. 逐批读取
jlongArray arrPtr = env->NewLongArray(1);
jlongArray schPtr = env->NewLongArray(1);
int rows;
while ((rows = env->CallIntMethod(reader, env->GetMethodID(cls, "readNextBatch", "([J[J)I"), arrPtr, schPtr)) > 0) {
    // 5. 还原为 Arrow RecordBatch
    jlong* arr = env->GetLongArrayElements(arrPtr, nullptr);
    jlong* sch = env->GetLongArrayElements(schPtr, nullptr);
    auto batch = arrow::ImportRecordBatch(
        reinterpret_cast<ArrowArray*>(arr[0]),
        reinterpret_cast<ArrowSchema*>(sch[0]));
    env->ReleaseLongArrayElements(arrPtr, arr, JNI_ABORT);
    env->ReleaseLongArrayElements(schPtr, sch, JNI_ABORT);

    // 处理 batch...

    env->CallVoidMethod(reader, env->GetMethodID(cls, "releaseBatch", "()V"));
}

// 6. 关闭
env->CallVoidMethod(reader, env->GetMethodID(cls, "close", "()V"));
jvm->DestroyJavaVM();
```
