/**
 * Iceberg Arrow C Data Interface — 端到端验证 (C++ → JNI → Java → Arrow C++ import)
 *
 * 编译:
 *   g++ -std=c++17 -o test_bridge_minimal test_bridge_minimal.cpp \
 *       -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
 *       -I/usr/include/x86_64-linux-gnu \
 *       -L${JAVA_HOME}/lib/server -ljvm \
 *       -larrow \
 *       -Wl,-rpath,${JAVA_HOME}/lib/server
 *
 * 运行:
 *   ./test_bridge_minimal <classpath> <config_json>
 */

#include <arrow/c/bridge.h>
#include <arrow/api.h>
#include <arrow/type.h>
#include <jni.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <memory>
#include <vector>

static JavaVM* create_jvm(const char* classpath) {
  JavaVM* jvm;
  JNIEnv* env;

  char* cp_opt = (char*)malloc(strlen(classpath) + 64);
  sprintf(cp_opt, "-Djava.class.path=%s", classpath);

  // Arrow Java 在 JDK 17+ 需要 --add-opens
  JavaVMOption options[4];
  options[0].optionString = cp_opt;
  options[1].optionString = (char*)"--add-opens=java.base/java.nio=ALL-UNNAMED";
  options[2].optionString = (char*)"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED";
  options[3].optionString = (char*)"--add-opens=java.base/java.lang=ALL-UNNAMED";

  JavaVMInitArgs vm_args;
  vm_args.version = JNI_VERSION_10;
  vm_args.nOptions = 4;
  vm_args.options = options;
  vm_args.ignoreUnrecognized = JNI_FALSE;

  jint rc = JNI_CreateJavaVM(&jvm, (void**)&env, &vm_args);
  free(cp_opt);

  if (rc != JNI_OK) {
    fprintf(stderr, "FAIL: Cannot create JVM, rc=%d\n", rc);
    return nullptr;
  }
  printf("PASS: JVM created\n");
  return jvm;
}

int main(int argc, char** argv) {
  if (argc < 3) {
    fprintf(stderr, "Usage: %s <classpath> <config_json>\n", argv[0]);
    return 1;
  }

  const char* classpath = argv[1];
  const char* config_json = argv[2];

  printf("========================================\n");
  printf("Iceberg Arrow C++ Import 端到端测试\n");
  printf("========================================\n\n");

  // ---- Step 1: 启动 JVM ----
  printf("--- Step 1: 启动 JVM ---\n");
  JavaVM* jvm = create_jvm(classpath);
  if (!jvm) return 1;

  JNIEnv* env;
  jvm->GetEnv((void**)&env, JNI_VERSION_10);

  // ---- Step 2: 创建 NativeIcebergReader ----
  printf("\n--- Step 2: 创建 NativeIcebergReader ---\n");
  jclass reader_cls = env->FindClass(
      "org/apache/iceberg/arrow/bridge/NativeIcebergReader");
  if (!reader_cls) {
    fprintf(stderr, "FAIL: Cannot find class\n");
    if (env->ExceptionCheck()) env->ExceptionDescribe();
    return 1;
  }

  jmethodID ctor = env->GetMethodID(reader_cls, "<init>", "()V");
  jobject reader = env->NewObject(reader_cls, ctor);
  printf("PASS: instance created\n");

  // ---- Step 3: 打开表 ----
  printf("\n--- Step 3: 打开 Iceberg 表 ---\n");
  printf("   config: %s\n", config_json);

  jmethodID open_m = env->GetMethodID(reader_cls, "openTable",
      "(Ljava/lang/String;)I");
  jstring jcfg = env->NewStringUTF(config_json);
  jint open_rc = env->CallIntMethod(reader, open_m, jcfg);
  env->DeleteLocalRef(jcfg);

  if (open_rc != 0) {
    fprintf(stderr, "FAIL: openTable rc=%d\n", open_rc);
    if (env->ExceptionCheck()) env->ExceptionDescribe();
    return 1;
  }
  printf("PASS: openTable\n");

  // ---- Step 4: 读取数据 ----
  printf("\n--- Step 4: 读取数据 ---\n");
  jmethodID read_m = env->GetMethodID(reader_cls, "readNextBatch", "([J[J)I");

  const int max_cols = 16;
  jlongArray array_ptrs  = env->NewLongArray(max_cols);
  jlongArray schema_ptrs = env->NewLongArray(max_cols);

  jint num_rows = env->CallIntMethod(reader, read_m, array_ptrs, schema_ptrs);
  if (num_rows <= 0) {
    fprintf(stderr, "FAIL: readNextBatch returned %d\n", num_rows);
    if (env->ExceptionCheck()) env->ExceptionDescribe();
    return 1;
  }
  printf("PASS: readNextBatch -> %d rows\n", num_rows);

  // ---- Step 5: Arrow C++ import ----
  printf("\n--- Step 5: Arrow C Data Interface → Arrow C++ import ---\n");

  jlong* array_vals  = env->GetLongArrayElements(array_ptrs, nullptr);
  jlong* schema_vals = env->GetLongArrayElements(schema_ptrs, nullptr);

  int actual_cols = 0;
  for (int i = 0; i < max_cols; i++) {
    if (array_vals[i] == 0) break;
    actual_cols++;
  }
  printf("   列数: %d\n", actual_cols);

  std::vector<std::shared_ptr<arrow::Array>> arrays;
  std::vector<std::shared_ptr<arrow::Field>> fields;

  for (int i = 0; i < actual_cols; i++) {
    auto* c_array  = reinterpret_cast<ArrowArray*>(array_vals[i]);
    auto* c_schema = reinterpret_cast<ArrowSchema*>(schema_vals[i]);

    printf("\n   --- 列 [%d] ---\n", i);
    printf("   ArrowArray*:  0x%016lx\n", (unsigned long)c_array);
    printf("   ArrowSchema*: 0x%016lx\n", (unsigned long)c_schema);

    // C Data Interface → Arrow C++ type
    auto type_result = arrow::ImportType(c_schema);
    if (!type_result.ok()) {
      fprintf(stderr, "FAIL: ImportType: %s\n",
              type_result.status().ToString().c_str());
      return 1;
    }
    auto type = *type_result;
    printf("   Type: %s\n", type->ToString().c_str());

    // C Data Interface → Arrow C++ array
    auto arr_result = arrow::ImportArray(c_array, type);
    if (!arr_result.ok()) {
      fprintf(stderr, "FAIL: ImportArray: %s\n",
              arr_result.status().ToString().c_str());
      return 1;
    }
    auto arr = *arr_result;
    printf("   Length: %ld, NullCount: %ld\n", arr->length(), arr->null_count());

    // 打印前 3 行数据
    std::string field_name = (c_schema->name) ? c_schema->name : "?";
    printf("   Values: ");
    if (auto* int_arr = dynamic_cast<arrow::Int32Array*>(arr.get())) {
      for (int64_t r = 0; r < arr->length() && r < 10; r++) {
        if (r > 0) printf(", ");
        if (int_arr->IsNull(r)) printf("NULL");
        else printf("%d", int_arr->Value(r));
      }
    } else if (auto* str_arr = dynamic_cast<arrow::StringArray*>(arr.get())) {
      for (int64_t r = 0; r < arr->length() && r < 10; r++) {
        if (r > 0) printf(", ");
        if (str_arr->IsNull(r)) printf("NULL");
        else printf("%s", str_arr->GetString(r).c_str());
      }
    } else {
      printf("(type: %s)", type->ToString().c_str());
    }
    printf("\n");

    fields.push_back(arrow::field(field_name, type));
    arrays.push_back(arr);
    printf("   -> Arrow C++ import 通过 ✓\n");
  }

  // ---- Step 6: 组装 RecordBatch 并验证 ----
  printf("\n--- Step 6: 组装 Arrow RecordBatch ---\n");
  auto schema = arrow::schema(fields);
  auto batch = arrow::RecordBatch::Make(schema, num_rows, arrays);
  printf("   RecordBatch: %ld rows × %d columns\n",
         (long)batch->num_rows(), batch->num_columns());

  // 通过 column 名称访问
  auto col_id = std::static_pointer_cast<arrow::Int32Array>(
      batch->GetColumnByName("id"));
  auto col_name = std::static_pointer_cast<arrow::StringArray>(
      batch->GetColumnByName("name"));

  printf("   id  : %d, %d, %d\n",
         col_id->Value(0), col_id->Value(1), col_id->Value(2));
  printf("   name: %s, %s, %s\n",
         col_name->GetString(0).c_str(),
         col_name->GetString(1).c_str(),
         col_name->GetString(2).c_str());

  // 数据验证
  bool data_ok = (col_id->Value(0) == 1 && col_id->Value(1) == 2 &&
                  col_id->Value(2) == 3 &&
                  col_name->GetString(0) == "alice" &&
                  col_name->GetString(1) == "bob" &&
                  col_name->GetString(2) == "carol");
  printf("   数据验证: %s\n", data_ok ? "通过 ✓" : "失败 ✗");
  if (!data_ok) return 1;

  env->ReleaseLongArrayElements(array_ptrs, array_vals, JNI_ABORT);
  env->ReleaseLongArrayElements(schema_ptrs, schema_vals, JNI_ABORT);

  // ---- Step 7: 释放 ----
  printf("\n--- Step 7: 释放资源 ---\n");
  env->CallVoidMethod(reader,
      env->GetMethodID(reader_cls, "releaseBatch", "()V"));
  printf("PASS: releaseBatch\n");
  env->CallVoidMethod(reader,
      env->GetMethodID(reader_cls, "close", "()V"));
  printf("PASS: close\n");

  env->DeleteLocalRef(array_ptrs);
  env->DeleteLocalRef(schema_ptrs);
  env->DeleteLocalRef(reader);

  // 必须在 DestroyJavaVM 之前清空 Arrow C++ 对象
  // 因为 ImportArray 接管了 C 结构体, 其 release 回调需要 JVM 线程
  arrays.clear();
  fields.clear();
  batch.reset();
  col_id.reset();
  col_name.reset();

  jvm->DestroyJavaVM();
  printf("PASS: JVM destroyed\n");

  printf("\n========================================\n");
  printf("ALL TESTS PASSED\n");
  printf("========================================\n");
  return 0;
}
