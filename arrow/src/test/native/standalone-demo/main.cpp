/**
 * 最小化示例：C++ 通过 JNI 读取 Iceberg 表，使用 Arrow C Data Interface 获取数据.
 *
 * 本文件演示外部 C++ 项目如何集成 iceberg-native-bridge fat jar.
 * 不需要 Maven/Gradle，只需要一个 jar 文件.
 *
 * 编译:
 *   mkdir build && cd build
 *   cmake .. && make
 *
 * 运行:
 *   cd build && ./iceberg_demo \
 *       ../../iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar \
 *       '{"catalogProps":{"warehouse":"/tmp/iceberg-e2e-warehouse"},"tableId":"default/test_table"}'
 */

#include <arrow/c/bridge.h>
#include <arrow/api.h>
#include <jni.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>

int main(int argc, char** argv) {
  if (argc < 3) {
    fprintf(stderr, "Usage: %s <fat-jar-path> <config-json>\n", argv[0]);
    fprintf(stderr, "Example:\n");
    fprintf(stderr, "  %s iceberg-arrow-1.12.0-SNAPSHOT-native-bridge.jar \\\n", argv[0]);
    fprintf(stderr, "    '{\"catalogProps\":{\"warehouse\":\"/data/iceberg\"},\"tableId\":\"db/table\"}'\n");
    return 1;
  }

  const char* jar_path = argv[1];
  const char* config_json = argv[2];

  // ============================================================
  // Step 1: 启动 JVM，classpath 只用一个 fat jar
  // ============================================================
  printf("[demo] 启动 JVM...\n");

  char cp[4096];
  snprintf(cp, sizeof(cp), "-Djava.class.path=%s", jar_path);

  JavaVMOption options[5];
  options[0].optionString = cp;
  options[1].optionString = (char*)"--add-opens=java.base/java.nio=ALL-UNNAMED";
  options[2].optionString = (char*)"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED";
  options[3].optionString = (char*)"--add-opens=java.base/java.lang=ALL-UNNAMED";
  // WSL 环境: G1 GC 可能与 Arrow 堆外内存操作冲突, 先用 SerialGC 规避
  options[4].optionString = (char*)"-XX:+UseSerialGC";

  JavaVMInitArgs vm_args;
  vm_args.version = JNI_VERSION_10;
  vm_args.nOptions = 5;
  vm_args.options = options;
  vm_args.ignoreUnrecognized = JNI_FALSE;

  JavaVM* jvm;
  JNIEnv* env;
  JNI_CreateJavaVM(&jvm, (void**)&env, &vm_args);

  // 打印 JDK 版本
  jclass sys_cls = env->FindClass("java/lang/System");
  jmethodID getprop = env->GetStaticMethodID(sys_cls, "getProperty",
      "(Ljava/lang/String;)Ljava/lang/String;");
  auto print_prop = [&](const char* key) {
    jstring v = (jstring)env->CallStaticObjectMethod(sys_cls, getprop,
        env->NewStringUTF(key));
    const char* s = env->GetStringUTFChars(v, nullptr);
    printf("[demo] %s: %s\n", key, s);
    env->ReleaseStringUTFChars(v, s);
  };
  print_prop("java.version");
  print_prop("os.name");
  print_prop("os.version");
  printf("[demo] JVM 已启动\n");

  // ============================================================
  // Step 2: 创建 NativeIcebergReader 并打开表
  // ============================================================
  printf("[demo] 打开 Iceberg 表...\n");

  jclass cls = env->FindClass("org/apache/iceberg/arrow/bridge/NativeIcebergReader");
  jobject reader = env->NewObject(cls, env->GetMethodID(cls, "<init>", "()V"));

  jstring jcfg = env->NewStringUTF(config_json);
  int rc = env->CallIntMethod(reader,
      env->GetMethodID(cls, "openTable", "(Ljava/lang/String;)I"), jcfg);
  env->DeleteLocalRef(jcfg);

  // JNI 异常检测必须在检查返回值之前, 因为异常时返回值不可靠
  if (env->ExceptionCheck()) {
    fprintf(stderr, "[demo] openTable 抛出 Java 异常:\n");
    env->ExceptionDescribe();
    env->ExceptionClear();
    return 1;
  }
  if (rc != 0) {
    fprintf(stderr, "[demo] 打开表失败, rc=%d\n", rc);
    return 1;
  }
  printf("[demo] 表已打开\n");

  // ============================================================
  // Step 3: 逐批读取，通过 Arrow C Data Interface 获取数据
  // ============================================================
  jmethodID read_m = env->GetMethodID(cls, "readNextBatch", "([J[J)I");
  jmethodID release_m = env->GetMethodID(cls, "releaseBatch", "()V");

  int total_rows = 0;

  while (true) {
    jlongArray array_ptrs  = env->NewLongArray(16);
    jlongArray schema_ptrs = env->NewLongArray(16);

    int num_rows = env->CallIntMethod(reader, read_m, array_ptrs, schema_ptrs);
    if (env->ExceptionCheck()) {
      fprintf(stderr, "[demo] readNextBatch 抛出 Java 异常:\n");
      env->ExceptionDescribe();
      env->ExceptionClear();
      break;
    }
    if (num_rows <= 0) break;

    jlong* array_vals  = env->GetLongArrayElements(array_ptrs, nullptr);
    jlong* schema_vals = env->GetLongArrayElements(schema_ptrs, nullptr);

    // 统计列数
    int num_cols = 0;
    while (num_cols < 16 && array_vals[num_cols] != 0) num_cols++;
    printf("[demo] 批次: %d 行, %d 列\n", num_rows, num_cols);

    // 对每列做 Arrow C Data Interface import
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    std::vector<std::shared_ptr<arrow::Field>> fields;

    for (int i = 0; i < num_cols; i++) {
      auto* c_arr  = reinterpret_cast<ArrowArray*>(array_vals[i]);
      auto* c_sch  = reinterpret_cast<ArrowSchema*>(schema_vals[i]);

      auto type = arrow::ImportType(c_sch).ValueOrDie();
      auto arr  = arrow::ImportArray(c_arr, type).ValueOrDie();

      fields.push_back(arrow::field(c_sch->name ? c_sch->name : "?", type));
      arrays.push_back(arr);
    }

    env->ReleaseLongArrayElements(array_ptrs, array_vals, JNI_ABORT);
    env->ReleaseLongArrayElements(schema_ptrs, schema_vals, JNI_ABORT);
    env->DeleteLocalRef(array_ptrs);
    env->DeleteLocalRef(schema_ptrs);

    // 组装 RecordBatch
    auto batch = arrow::RecordBatch::Make(arrow::schema(fields), num_rows, arrays);

    // 打印数据
    auto col0 = batch->column(0);
    auto col1 = batch->column(1);
    for (int64_t r = 0; r < batch->num_rows(); r++) {
      printf("  row %ld: ", (long)r);
      // 简单类型输出: int32 或 string
      if (auto* i32 = dynamic_cast<arrow::Int32Array*>(col0.get())) {
        printf("id=%d", i32->Value(r));
      }
      if (auto* str = dynamic_cast<arrow::StringArray*>(col1.get())) {
        printf(", name=%s", str->GetString(r).c_str());
      }
      printf("\n");
    }

    total_rows += num_rows;

    // 释放当前批次 (必须在清空 Arrow 对象之前)
    arrays.clear();
    fields.clear();
    batch.reset();
    env->CallVoidMethod(reader, release_m);
  }

  printf("[demo] 共读取 %d 行\n", total_rows);

  // ============================================================
  // Step 4: 关闭
  // ============================================================
  env->CallVoidMethod(reader, env->GetMethodID(cls, "close", "()V"));
  env->DeleteLocalRef(reader);
  jvm->DestroyJavaVM();
  printf("[demo] 完成\n");

  return 0;
}
