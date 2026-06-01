# C/C++ → JNI → Java 端到端测试

## 文件说明

| 文件 | 说明 |
|------|------|
| `NativeIcebergReader.h` | JNI 头文件，定义 C 侧可调用的 Java 方法签名 |
| `test_bridge_minimal.c` | C 测试（无需 libarrow）：验证 JNI 调用 + Arrow C 结构体字段 |
| `test_bridge_minimal.cpp` | C++ 测试（需 libarrow）：完整 Arrow C Data Interface import → RecordBatch |
| `SetupTestTable.java` | Java 辅助：创建测试用 Iceberg 表并输出 JSON 配置 |

## 依赖

| 依赖 | C 测试 (`.c`) | C++ 测试 (`.cpp`) |
|------|:--:|:--:|
| JDK 17+ (libjvm.so) | 是 | 是 |
| gcc / g++ | gcc | g++ (C++20) |
| libarrow.so | **否** | 是 |

## C 测试（无需 libarrow）

```bash
# 先设置 JAVA_HOME（若未设置）
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))

gcc -o test_bridge_c test_bridge_minimal.c \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    -Wl,-rpath,${JAVA_HOME}/lib/server
```

## C++ 测试（需要 libarrow）

```bash
# 先设置 JAVA_HOME（若未设置）
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))

g++ -std=c++20 -o test_bridge_cpp test_bridge_minimal.cpp \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    $(pkg-config --cflags --libs arrow) \
    -Wl,-rpath,${JAVA_HOME}/lib/server
```

## 安装 libarrow

```bash
# Debian/Ubuntu
sudo apt install libarrow-dev

# conda (无需 sudo)
conda install -c conda-forge libarrow
```

## 运行

### 1. 编译 Java 侧

```bash
cd <iceberg-root>
./gradlew :iceberg-arrow:compileJava
```

### 2. 创建测试表

```bash
java -cp <full-classpath> SetupTestTable /tmp/iceberg-e2e-warehouse
```

SetupTestTable 输出一行 JSON 到 stdout。

### 3. 运行测试

```bash
# C 版本
./test_bridge_c "<classpath>" '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'

# C++ 版本
./test_bridge_cpp "<classpath>" '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

JVM 启动参数（代码内已包含）：

```
-Djava.class.path=<classpath>
--add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/java.lang=ALL-UNNAMED
```

## C++ 版本预期输出

```
========================================
Iceberg Arrow C++ Import 端到端测试
========================================
...
--- Step 5: Arrow C Data Interface → Arrow C++ import ---
   --- 列 [0] ---
   Type: int32, Length: 3, NullCount: 0
   Values: 1, 2, 3
   -> Arrow C++ import 通过 ✓

   --- 列 [1] ---
   Type: string, Length: 3, NullCount: 0
   Values: alice, bob, carol
   -> Arrow C++ import 通过 ✓

--- Step 6: 组装 Arrow RecordBatch ---
   RecordBatch: 3 rows × 2 columns
   id  : 1, 2, 3
   name: alice, bob, carol
   数据验证: 通过 ✓

========================================
ALL TESTS PASSED
========================================
```
