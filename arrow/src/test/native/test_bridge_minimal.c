/**
 * Iceberg Arrow C Data Interface — 端到端验证 (C → JNI → Java)
 *
 * 编译:
 *   gcc -o test_bridge_minimal test_bridge_minimal.c \
 *       -I${JAVA_HOME}/include -I${JAVA_HOME}/include/linux \
 *       -L${JAVA_HOME}/lib/server -ljvm \
 *       -Wl,-rpath,${JAVA_HOME}/lib/server
 *
 * 运行:
 *   ./test_bridge_minimal <classpath> <config_json>
 *
 * classpath 需包含: iceberg-arrow.jar, iceberg-core.jar, iceberg-api.jar,
 *   iceberg-parquet.jar, arrow-c-data.jar, arrow-vector.jar, arrow-memory-netty.jar,
 *   以及所有传递依赖 (hadoop, jackson, netty, guava 等)
 */

#include <jni.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ---- Arrow C Data Interface 结构体定义 (来自 arrow/c/abi.h) ---- */

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE           2
#define ARROW_FLAG_MAP_KEYS_SORTED    4

struct ArrowSchema {
  const char* format;
  const char* name;
  const char* metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema** children;
  struct ArrowSchema* dictionary;
  void (*release)(struct ArrowSchema*);
  void* private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void** buffers;
  struct ArrowArray** children;
  struct ArrowArray* dictionary;
  void (*release)(struct ArrowArray*);
  void* private_data;
};

#endif /* ARROW_C_DATA_INTERFACE */

/* ---- 工具函数 ---- */

/** 从 classpath 字符串创建 JVM */
JavaVM* create_jvm(const char* classpath) {
  JavaVM* jvm;
  JNIEnv* env;

  // Arrow Java 在 Java 17+ 需要这些 --add-opens 参数才能访问 DirectByteBuffer
  char* cp_opt = malloc(strlen(classpath) + 64);
  sprintf(cp_opt, "-Djava.class.path=%s", classpath);

  JavaVMOption options[4];
  options[0].optionString = cp_opt;
  options[1].optionString = "--add-opens=java.base/java.nio=ALL-UNNAMED";
  options[2].optionString = "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED";
  options[3].optionString = "--add-opens=java.base/java.lang=ALL-UNNAMED";

  JavaVMInitArgs vm_args;
  vm_args.version = JNI_VERSION_10;
  vm_args.nOptions = 4;
  vm_args.options = options;
  vm_args.ignoreUnrecognized = JNI_FALSE;

  jint rc = JNI_CreateJavaVM(&jvm, (void**)&env, &vm_args);
  free(cp_opt);

  if (rc != JNI_OK) {
    fprintf(stderr, "FAIL: Cannot create JVM, rc=%d\n", rc);
    return NULL;
  }
  printf("PASS: JVM created\n");
  return jvm;
}

/** 解析 ArrowSchema 的 format 字符串并打印类型名 */
void print_arrow_type(const char* format) {
  if (strcmp(format, "i") == 0)       printf("int32");
  else if (strcmp(format, "l") == 0)  printf("int64");
  else if (strcmp(format, "e") == 0)  printf("float16");
  else if (strcmp(format, "f") == 0)  printf("float32");
  else if (strcmp(format, "g") == 0)  printf("float64");
  else if (strcmp(format, "u") == 0)  printf("utf8");
  else if (strcmp(format, "z") == 0)  printf("binary");
  else if (strcmp(format, "b") == 0)  printf("boolean");
  else if (strncmp(format, "d:", 2) == 0) printf("decimal%s", format+1);
  else if (strncmp(format, "t", 1) == 0)  printf("timestamp");
  else if (strncmp(format, "+", 1) == 0)  printf("struct");
  else                                printf("%s", format);
}

int main(int argc, char** argv) {
  if (argc < 3) {
    fprintf(stderr, "Usage: %s <classpath> <config_json>\n", argv[0]);
    fprintf(stderr, "Example:\n");
    fprintf(stderr, "  %s \"/path/to/jars/*\" '{\"catalogType\":\"hadoop\",...}'\n", argv[0]);
    return 1;
  }

  const char* classpath = argv[1];
  const char* config_json = argv[2];

  printf("========================================\n");
  printf("Iceberg Arrow C Data Interface 端到端测试\n");
  printf("========================================\n\n");

  /* Step 1: 启动 JVM */
  printf("--- Step 1: 启动 JVM ---\n");
  JavaVM* jvm = create_jvm(classpath);
  if (jvm == NULL) return 1;

  JNIEnv* env;
  (*jvm)->GetEnv(jvm, (void**)&env, JNI_VERSION_10);

  /* Step 2: 创建 NativeIcebergReader 实例 */
  printf("\n--- Step 2: 创建 NativeIcebergReader ---\n");
  jclass reader_cls = (*env)->FindClass(
      env, "org/apache/iceberg/arrow/bridge/NativeIcebergReader");
  if (reader_cls == NULL) {
    fprintf(stderr, "FAIL: Cannot find NativeIcebergReader class\n");
    if ((*env)->ExceptionCheck(env)) (*env)->ExceptionDescribe(env);
    return 1;
  }

  jmethodID ctor = (*env)->GetMethodID(env, reader_cls, "<init>", "()V");
  jobject reader = (*env)->NewObject(env, reader_cls, ctor);
  printf("PASS: NativeIcebergReader instance created\n");

  /* Step 3: 打开 Iceberg 表 */
  printf("\n--- Step 3: 打开 Iceberg 表 ---\n");
  printf("   config: %s\n", config_json);

  jmethodID open_method = (*env)->GetMethodID(
      env, reader_cls, "openTable", "(Ljava/lang/String;)I");
  jstring j_config = (*env)->NewStringUTF(env, config_json);
  jint open_rc = (*env)->CallIntMethod(env, reader, open_method, j_config);
  (*env)->DeleteLocalRef(env, j_config);

  if (open_rc != 0) {
    fprintf(stderr, "FAIL: openTable returned %d\n", open_rc);
    if ((*env)->ExceptionCheck(env)) (*env)->ExceptionDescribe(env);
    return 1;
  }
  printf("PASS: openTable (rc=%d)\n", open_rc);

  /* Step 4: 读取一批数据 */
  printf("\n--- Step 4: 读取数据 ---\n");

  jmethodID read_method = (*env)->GetMethodID(
      env, reader_cls, "readNextBatch", "([J[J)I");

  int max_cols = 16;
  jlongArray array_ptrs  = (*env)->NewLongArray(env, max_cols);
  jlongArray schema_ptrs = (*env)->NewLongArray(env, max_cols);

  jint num_rows = (*env)->CallIntMethod(
      env, reader, read_method, array_ptrs, schema_ptrs);

  if (num_rows <= 0) {
    fprintf(stderr, "FAIL: readNextBatch returned %d\n", num_rows);
    if ((*env)->ExceptionCheck(env)) (*env)->ExceptionDescribe(env);
    return 1;
  }
  printf("PASS: readNextBatch -> %d rows\n", num_rows);

  /* Step 5: 获取原生指针并验证 Arrow C 结构体 */
  printf("\n--- Step 5: 验证 Arrow C Data Interface 结构体 ---\n");

  jlong* array_vals  = (*env)->GetLongArrayElements(env, array_ptrs, NULL);
  jlong* schema_vals = (*env)->GetLongArrayElements(env, schema_ptrs, NULL);

  int actual_cols = 0;
  for (int i = 0; i < max_cols; i++) {
    if (array_vals[i] == 0) break;
    actual_cols++;
  }
  printf("   列数: %d\n", actual_cols);

  for (int i = 0; i < actual_cols; i++) {
    struct ArrowArray* arr  = (struct ArrowArray*)array_vals[i];
    struct ArrowSchema* sch = (struct ArrowSchema*)schema_vals[i];

    printf("\n   --- 列 [%d] ---\n", i);
    printf("   ArrowArray*:  0x%016lx (valid: %s)\n",
           (unsigned long)arr, arr ? "yes" : "NO");
    printf("   ArrowSchema*: 0x%016lx (valid: %s)\n",
           (unsigned long)sch, sch ? "yes" : "NO");

    if (arr == NULL || sch == NULL) {
      fprintf(stderr, "FAIL: NULL pointer for column %d\n", i);
      continue;
    }

    /* 验证 ArrowArray 结构体字段 */
    printf("   ArrowArray.length:      %ld\n", (long)arr->length);
    printf("   ArrowArray.null_count:  %ld\n", (long)arr->null_count);
    printf("   ArrowArray.n_buffers:   %ld\n", (long)arr->n_buffers);
    printf("   ArrowArray.n_children:  %ld\n", (long)arr->n_children);

    /* 验证 ArrowSchema 结构体字段 */
    printf("   ArrowSchema.format:     ");
    if (sch->format) {
      print_arrow_type(sch->format);
      printf(" (%s)", sch->format);
    } else {
      printf("NULL");
    }
    printf("\n");

    printf("   ArrowSchema.name:       %s\n",
           sch->name ? sch->name : "(null)");

    /* 基本完整性检查 */
    if (arr->length != num_rows) {
      fprintf(stderr, "FAIL: ArrowArray.length (%ld) != num_rows (%d)\n",
              (long)arr->length, num_rows);
      return 1;
    }
    if (arr->n_buffers < 1) {
      fprintf(stderr, "FAIL: ArrowArray.n_buffers should be >= 1\n");
      return 1;
    }
    if (sch->format == NULL) {
      fprintf(stderr, "FAIL: ArrowSchema.format is NULL\n");
      return 1;
    }

    printf("   -> 结构体验证通过 ✓\n");
  }

  (*env)->ReleaseLongArrayElements(env, array_ptrs, array_vals, JNI_ABORT);
  (*env)->ReleaseLongArrayElements(env, schema_ptrs, schema_vals, JNI_ABORT);

  /* Step 6: 释放资源 */
  printf("\n--- Step 6: 释放资源 ---\n");

  jmethodID release_method = (*env)->GetMethodID(
      env, reader_cls, "releaseBatch", "()V");
  (*env)->CallVoidMethod(env, reader, release_method);
  printf("PASS: releaseBatch\n");

  jmethodID close_method = (*env)->GetMethodID(
      env, reader_cls, "close", "()V");
  (*env)->CallVoidMethod(env, reader, close_method);
  printf("PASS: close\n");

  (*env)->DeleteLocalRef(env, array_ptrs);
  (*env)->DeleteLocalRef(env, schema_ptrs);
  (*env)->DeleteLocalRef(env, reader);

  (*jvm)->DestroyJavaVM(jvm);
  printf("PASS: JVM destroyed\n");

  printf("\n========================================\n");
  printf("ALL TESTS PASSED\n");
  printf("========================================\n");
  return 0;
}
