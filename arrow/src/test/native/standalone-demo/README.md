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

### S3 表（AWS / MinIO）

> fat jar 是基座，**本地 / HDFS 开箱即用（已测试通过）**。S3 验证结果：S3A 连接 MinIO 成功，`NoSuchTableException`（表路径不存在），代码链路全通。classpath 需加 `hadoop-aws` + AWS SDK v2 jar。

| 模式 | classpath |
|------|-----------|
| 本地 / HDFS | `fat.jar` |
| S3 (S3A 路径) | `fat.jar:hadoop-aws-3.4.3.jar:aws-java-sdk-bundle-1.12.780.jar` |
| S3 (REST Catalog) | `fat.jar:iceberg-aws-1.12.0-SNAPSHOT.jar` |
| S3 (Glue Catalog) | `fat.jar:iceberg-aws-1.12.0-SNAPSHOT.jar:bundle-2.30.28.jar` |

classpath 用冒号分隔，传给 `iceberg_demo` 第一个参数：

```bash
# Catalog 模式 (REST + S3, 推荐)
./iceberg_demo iceberg-arrow-*-native-bridge.jar:iceberg-aws-1.12.0-SNAPSHOT.jar \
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

# 直接路径模式 (S3A)
./iceberg_demo iceberg-arrow-*-native-bridge.jar:hadoop-aws-3.4.3.jar:aws-java-sdk-bundle-1.12.780.jar \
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
./iceberg_demo iceberg-arrow-*-native-bridge.jar:hadoop-aws-3.4.3.jar:aws-java-sdk-bundle-1.12.780.jar \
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

### Glacier / 阿里云 OSS / GCS 等

- 在 classpath 上加对应的 Hadoop FileSystem 实现 jar
- 在 `catalogProps` 中添加 `fs.*` 配置（注入 Hadoop Configuration）
- 或用 Catalog 模式，由 Catalog 服务端统一管理存储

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
