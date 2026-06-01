# Iceberg C++ 最小化示例

演示外部 C++ 项目如何通过一个 fat jar 读取 Iceberg 表数据（Arrow 格式）。

## 前置依赖

```bash
sudo apt install openjdk-17-jdk build-essential libarrow-dev pkg-config
```

## 准备 fat jar

在 iceberg 仓库中构建（只需一次）：

```bash
cd <iceberg-root>
./gradlew :iceberg-arrow:shadowJar
# 产物: arrow/build/libs/iceberg-arrow-*-native-bridge.jar
```

把 jar 复制到本目录:

```bash
cp arrow/build/libs/iceberg-arrow-*-native-bridge.jar standalone-demo/
```

## 编译 & 运行（三选一）

### 方式 1: 简单脚本

```bash
./build.sh
```

### 方式 2: g++ 直接编译

```bash
JAVA_HOME=${JAVA_HOME:-$(dirname $(dirname $(readlink -f $(which java))))}
g++ -std=c++20 -o iceberg_demo main.cpp \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    $(pkg-config --cflags --libs arrow) \
    -Wl,-rpath,${JAVA_HOME}/lib/server
```

### 方式 3: CMake

```bash
mkdir -p build && cd build
cmake .. && make
```

## 运行

```bash
./iceberg_demo \
    iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar \
    '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

参数说明:
- `argv[1]`: fat jar 路径
- `argv[2]`: JSON 配置 (warehouse + tableId)

## 预期输出

```
[demo] 启动 JVM...
[demo] JVM 已启动
[demo] 打开 Iceberg 表...
[demo] 表已打开
[demo] 批次: 3 行, 2 列
  row 0: id=1, name=alice
  row 1: id=2, name=bob
  row 2: id=3, name=carol
[demo] 共读取 3 行
[demo] 完成
```

## 集成到自己的项目

```cpp
// 核心步骤就三步:

// 1. 启动 JVM，classpath 指向 fat jar
JavaVM* jvm; JNIEnv* env;
JNI_CreateJavaVM(&jvm, (void**)&env, &vm_args);

// 2. 打开表
jclass cls = env->FindClass("org/apache/iceberg/arrow/bridge/NativeIcebergReader");
jobject reader = env->NewObject(cls, ctor);
env->CallIntMethod(reader, openTable, env->NewStringUTF(config_json));

// 3. 逐批读取，拿到 ArrowArray* 后 import
while (env->CallIntMethod(reader, readNextBatch, array_ptrs, schema_ptrs) > 0) {
    auto arr = arrow::ImportArray((ArrowArray*)ptr, type).ValueOrDie();
    // 使用 arr 做计算...
}
```

不需要 Maven、Gradle，不需要管理 Java 依赖，只需要一个 jar 文件。
