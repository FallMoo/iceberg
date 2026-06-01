# C → JNI → Java 端到端测试

## 文件说明

| 文件 | 说明 |
|------|------|
| `NativeIcebergReader.h` | JNI 头文件, 定义 C 侧可调用的 Java 方法签名 |
| `test_bridge_minimal.c` | C 测试程序: 启动 JVM → 打开 Iceberg 表 → 读取 Arrow C 结构体 → 验证 |
| `SetupTestTable.java` | Java 辅助: 创建测试用 Iceberg 表并输出 JSON 配置 |

## 编译

```bash
# 1. 先编译 Java 侧 (生成 NativeIcebergReader.class)
cd <iceberg-root>
./gradlew :iceberg-arrow:compileJava

# 2. 编译 C 测试
gcc -o test_bridge_minimal test_bridge_minimal.c \
    -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
    -L${JAVA_HOME}/lib/server -ljvm \
    -Wl,-rpath,${JAVA_HOME}/lib/server

# 3. 创建测试表
TEST_CP=$(./gradlew -q :iceberg-arrow:cp)  # 或用完整 classpath
java -cp $TEST_CP SetupTestTable /tmp/iceberg-e2e-warehouse

# 4. 运行 C 测试
./test_bridge_minimal "$TEST_CP" '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
```

## 预期输出

```
ALL TESTS PASSED
```

## 依赖

- JDK 17+ (提供 libjvm.so 和 JNI 头文件)
- gcc
- 无需 libarrow.so (Arrow C 结构体定义内嵌在测试代码中)
