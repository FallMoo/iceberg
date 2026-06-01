# C/C++ → JNI → Java 端到端测试

## 一键运行（C++ 版本，需 libarrow）

```bash
# 在 iceberg 仓库根目录执行

# 1. 编译 fat jar（打包所有依赖，只需运行一次）
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))
./gradlew :iceberg-arrow:shadowJar

# 2. 编译 C++ 测试
cd arrow/src/test/native
g++ -std=c++20 -o test_bridge_cpp test_bridge_minimal.cpp \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    $(pkg-config --cflags --libs arrow) \
    -Wl,-rpath,${JAVA_HOME}/lib/server
cd -

# 3. 创建测试表
JAR=arrow/build/libs/iceberg-arrow-*-native-bridge.jar
java -cp $JAR SetupTestTable /tmp/iceberg-e2e-warehouse

# 4. 运行 C++ 测试
./arrow/src/test/native/test_bridge_cpp \
    $JAR \
    '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

## 一键运行（C 版本，无需 libarrow）

```bash
export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))
./gradlew :iceberg-arrow:shadowJar

cd arrow/src/test/native
gcc -o test_bridge_c test_bridge_minimal.c \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    -Wl,-rpath,${JAVA_HOME}/lib/server
cd -

JAR=arrow/build/libs/iceberg-arrow-*-native-bridge.jar
java -cp $JAR SetupTestTable /tmp/iceberg-e2e-warehouse

./arrow/src/test/native/test_bridge_c \
    $JAR \
    '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

## 外部项目使用 fat jar

fat jar 位于 `arrow/build/libs/iceberg-arrow-<version>-native-bridge.jar`（~120MB），包含全部运行时依赖。外部 C/C++ 项目用它作为 JVM classpath 即可：

```bash
g++ -std=c++20 my_app.cpp \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm -larrow \
    -Wl,-rpath,${JAVA_HOME}/lib/server

./my_app iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar \
    '{"catalogProps":{"warehouse":"/data/iceberg"},"tableId":"db.table"}'
```

## 预期输出

```
========================================
Iceberg Arrow C++ Import 端到端测试
========================================
...
   --- 列 [0] ---
   Type: int32, Length: 3, NullCount: 0
   Values: 1, 2, 3
   -> Arrow C++ import 通过 ✓

   --- 列 [1] ---
   Type: string, Length: 3, NullCount: 0
   Values: alice, bob, carol
   -> Arrow C++ import 通过 ✓

   RecordBatch: 3 rows × 2 columns
   id  : 1, 2, 3
   name: alice, bob, carol
   数据验证: 通过 ✓

ALL TESTS PASSED
```

## 依赖安装

| 依赖 | 安装命令 |
|------|----------|
| JDK 17+ | `sudo apt install openjdk-17-jdk` |
| gcc/g++ | `sudo apt install build-essential` |
| libarrow（C++ 版本） | `sudo apt install libarrow-dev` |
| pkg-config | `sudo apt install pkg-config` |

## 文件说明

| 文件 | 说明 |
|------|------|
| `test_bridge_minimal.c` | C 测试（无 libarrow）：验证 JNI + Arrow C 结构体 |
| `test_bridge_minimal.cpp` | C++ 测试（需 libarrow）：完整 import → RecordBatch |
| `NativeIcebergReader.h` | JNI 头文件 |
| `SetupTestTable.java` | 创建测试表，输出 JSON 配置 |

## JVM 参数说明

测试程序启动 JVM 时已自动设置：

```
--add-opens=java.base/java.nio=ALL-UNNAMED     # Arrow MemoryUtil
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED   # Netty
--add-opens=java.base/java.lang=ALL-UNNAMED    # 反射
```
