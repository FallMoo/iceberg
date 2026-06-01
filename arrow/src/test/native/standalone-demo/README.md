# Iceberg C++ 最小化示例

演示外部 C++ 项目如何通过一个 fat jar 读取 Iceberg 表数据（Arrow 格式）。

## 前置依赖

```bash
sudo apt install openjdk-17-jdk build-essential libarrow-dev pkg-config
```

## 准备 fat jar

```bash
cd <iceberg-root>
./gradlew :iceberg-arrow:shadowJar
```

产物位置（不需要复制到本目录，直接引用即可）：

```
arrow/build/libs/iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar  (~120MB)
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

参数: `<fat-jar-path> <config-json>`

### 本地 / HDFS 表

```bash
# 直接路径模式
./iceberg_demo iceberg-arrow-*-native-bridge.jar \
    '{"catalogProps":{"warehouse":"/data/iceberg"},"tableId":"db/table"}'

# Catalog 模式 (HadoopCatalog)
./iceberg_demo iceberg-arrow-*-native-bridge.jar \
    '{"catalogType":"hadoop","catalogProps":{"type":"hadoop","warehouse":"/data/iceberg"},"tableId":"db.table"}'
```

### S3 表（AWS）

```bash
# Catalog 模式 (REST + S3, 推荐)
./iceberg_demo iceberg-arrow-*-native-bridge.jar \
    '{
      "catalogType":"rest",
      "catalogProps":{
        "type":"rest",
        "uri":"https://catalog.mycompany.com/v1",
        "warehouse":"s3://my-bucket/warehouse",
        "io-impl":"org.apache.iceberg.aws.s3.S3FileIO"
      },
      "tableId":"db.table"
    }'

# 直接路径模式 (S3A, 需要 hadoop-aws jar)
./iceberg_demo iceberg-arrow-*-native-bridge.jar \
    '{
      "catalogProps":{
        "warehouse":"s3a://my-bucket/warehouse",
        "fs.s3a.access.key":"AKIAIOSFODNN7EXAMPLE",
        "fs.s3a.secret.key":"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "fs.s3a.endpoint":"https://s3.amazonaws.com"
      },
      "tableId":"db/table"
    }'
```

### MinIO（S3 兼容）

```bash
./iceberg_demo iceberg-arrow-*-native-bridge.jar \
    '{
      "catalogProps":{
        "warehouse":"s3a://iceberg/warehouse",
        "fs.s3a.access.key":"minioadmin",
        "fs.s3a.secret.key":"minioadmin",
        "fs.s3a.endpoint":"http://localhost:9000",
        "fs.s3a.path.style.access":"true"
      },
      "tableId":"db/table"
    }'
```

### Glacier / 阿里云 OSS 等

在 `catalogProps` 中添加对应 Hadoop FileSystem 配置 (`fs.*` 前缀) 即可。配置会自动注入 `HadoopTables` 的 `Configuration` 对象。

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
