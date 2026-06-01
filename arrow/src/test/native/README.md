# C → JNI → Java 端到端测试

## 文件说明

| 文件 | 说明 |
|------|------|
| `NativeIcebergReader.h` | JNI 头文件，定义 C 侧可调用的 Java 方法签名 |
| `test_bridge_minimal.c` | C 测试程序：启动 JVM → 打开 Iceberg 表 → 读取 Arrow C 结构体 → 验证 |
| `SetupTestTable.java` | Java 辅助：创建测试用 Iceberg 表并输出 JSON 配置 |

## 依赖

| 依赖 | 用途 | 必需 |
|------|------|------|
| JDK 17+ | 提供 `libjvm.so` 和 JNI 头文件 | 是 |
| gcc | 编译 C 测试 | 是 |
| libarrow.so | Arrow C++ 导入 (`arrow::ImportArray`) | **否** — 当前测试不依赖 |

当前 C 测试将 Arrow C Data Interface 结构体定义内嵌在代码中，通过验证结构体字段（length、format、n_buffers 等）来证明指针有效。如需在 C++ 侧使用 `arrow::ImportArray()` / `arrow::ImportType()` 还原为 `arrow::RecordBatch`，则需安装 Arrow C++ 库。

## 编译和运行

### 1. 编译 Java 侧

```bash
cd <iceberg-root>
./gradlew :iceberg-arrow:compileJava
```

### 2. 编译 C 测试

```bash
gcc -o test_bridge_minimal test_bridge_minimal.c \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    -Wl,-rpath,${JAVA_HOME}/lib/server
```

### 3. 创建测试表

```bash
# classpath 需包含 iceberg-arrow 模块及其所有依赖
java -cp <full-classpath> SetupTestTable /tmp/iceberg-e2e-warehouse
```

SetupTestTable 会输出一行 JSON 到 stdout，供 C 测试使用。

### 4. 运行 C 测试

```bash
./test_bridge_minimal "<classpath>" '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

C 测试程序内部调用 `JNI_CreateJavaVM` 时的 VM options 包含：

```
-Djava.class.path=<classpath>
--add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/java.lang=ALL-UNNAMED
```

这三个 `--add-opens` 是 Arrow Java 在 Java 17+ 上运行所必需的。

## 预期输出

```
========================================
Iceberg Arrow C Data Interface 端到端测试
========================================
...
--- Step 5: 验证 Arrow C Data Interface 结构体 ---
   列数: 2

   --- 列 [0] ---
   ArrowArray.length:      3
   ArrowArray.null_count:  0
   ArrowArray.n_buffers:   2
   ArrowSchema.format:     int32 (i)
   ArrowSchema.name:       id
   -> 结构体验证通过 ✓

   --- 列 [1] ---
   ArrowArray.length:      3
   ArrowArray.n_buffers:   3
   ArrowSchema.format:     utf8 (u)
   ArrowSchema.name:       name
   -> 结构体验证通过 ✓
...
========================================
ALL TESTS PASSED
========================================
```

## 下一步：集成 libarrow

当前测试证明了 C→JNI→Java→Arrow 指针链路完整。如需在 C++ 侧以原生 Arrow API 使用数据：

```cpp
// 需要 libarrow.so 和 arrow/c/bridge.h
#include <arrow/c/bridge.h>

// 拿到 Java 返回的原生指针后：
auto* c_array = reinterpret_cast<ArrowArray*>(arrayPtrs[i]);
auto* c_schema = reinterpret_cast<ArrowSchema*>(schemaPtrs[i]);

// 导入为 Arrow C++ 对象
auto type = arrow::ImportType(c_schema).ValueOrDie();
auto array = arrow::ImportArray(c_array, type).ValueOrDie();

// 组装 RecordBatch
auto batch = arrow::RecordBatch::Make(schema, num_rows, {array});
```

安装 Arrow C++：

```bash
# Debian/Ubuntu (需要 sudo)
sudo apt install libarrow-dev

# 或通过 conda (无需 sudo)
conda install -c conda-forge libarrow
```
