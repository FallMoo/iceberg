/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.arrow.bridge;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * JNI 入口类 — C/C++ 通过 JNI 调用此类的方法来读取 Iceberg 表.
 *
 * <p>支持两种加载模式:
 *
 * <ul>
 *   <li><b>Catalog 模式</b> (推荐): 通过 {@code catalogType} + {@code catalogProps} 使用
 *       REST/Hive/Glue 等标准 Catalog. 自动处理 S3 等对象存储配置.
 *   <li><b>直接路径模式</b>: 只提供 {@code warehouse} + {@code tableId}, 使用 HadoopTables 直接加载
 *       表路径. 适用于本地 / HDFS. 如需 S3, 在 catalogProps 中添加 {@code fs.s3a.*} 等 Hadoop 配置.
 * </ul>
 *
 * <p>JSON 配置示例:
 *
 * <pre>{@code
 * // Catalog 模式 (REST + S3)
 * {
 *   "catalogType": "rest",
 *   "catalogProps": {
 *     "type": "rest",
 *     "uri": "https://catalog.mycompany.com/v1",
 *     "warehouse": "s3://my-bucket/warehouse",
 *     "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"
 *   },
 *   "tableId": "db.table"
 * }
 *
 * // 直接路径模式 (本地 / HDFS)
 * {
 *   "catalogProps": {
 *     "warehouse": "/data/iceberg"
 *   },
 *   "tableId": "db/table"
 * }
 *
 * // 直接路径模式 (MinIO / S3-compatible) — 待 S3 环境验证
 * {
 *   "catalogProps": {
 *     "warehouse": "s3a://my-bucket/warehouse",
 *     "fs.s3a.access.key": "minioadmin",
 *     "fs.s3a.secret.key": "minioadmin",
 *     "fs.s3a.endpoint": "http://localhost:9000",
 *     "fs.s3a.path.style.access": "true"
 *   },
 *   "tableId": "db/table"
 * }
 *
 * // 测试状态: 本地文件系统已通过; S3/MinIO S3A 连接已验证(MinIO), 表路径存在性问题待排查
 * }</pre>
 */
public class NativeIcebergReader {

  private IcebergArrowBridge bridge;

  /** C 侧调用: 打开 Iceberg 表. */
  public int openTable(String configJson) {
    try {
      TableConfig config = parseConfig(configJson);
      Table table;

      if (config.catalogType != null && !config.catalogType.isEmpty()) {
        // ---- Catalog 模式 ----
        Map<String, String> catProps = new HashMap<>(config.catalogProps);
        // 确保 type 在 catalogProps 中 (CatalogUtil 需要)
        if (!catProps.containsKey("type")) {
          catProps.put("type", config.catalogType);
        }
        Catalog catalog =
            CatalogUtil.buildIcebergCatalog("native-reader", catProps, new Configuration());
        table = catalog.loadTable(TableIdentifier.parse(config.tableId));
        System.out.println("[NativeIcebergReader] Catalog 模式: " + config.catalogType);
      } else {
        // ---- 直接路径模式 ----
        String warehouse = config.catalogProps.get("warehouse");
        String tablePath = warehouse + "/" + config.tableId;

        // 将 fs.* / s3.* 等 Hadoop 配置注入到 Configuration
        Configuration hadoopConf = new Configuration();
        for (Map.Entry<String, String> e : config.catalogProps.entrySet()) {
          if (e.getKey().startsWith("fs.") || e.getKey().startsWith("s3.")) {
            hadoopConf.set(e.getKey(), e.getValue());
          }
        }
        org.apache.iceberg.hadoop.HadoopTables tables =
            new org.apache.iceberg.hadoop.HadoopTables(hadoopConf);
        table = tables.load(tablePath);
        System.out.println("[NativeIcebergReader] 直接路径模式: " + tablePath);
      }

      bridge = new IcebergArrowBridge();
      bridge.openTable(table, null);
      System.out.println("[NativeIcebergReader] 表已打开: " + config.tableId);
      return 0;
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] openTable 失败: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  /** C 侧调用: 读取下一批数据. 返回行数, 0 表示无更多数据, -1 表示错误. */
  public int readNextBatch(long[] arrayPtrs, long[] schemaPtrs) {
    try {
      if (!bridge.readNextBatch()) {
        return 0;
      }
      int n = bridge.numColumns();
      for (int i = 0; i < n; i++) {
        arrayPtrs[i] = bridge.getArrowArrayPointer(i);
        schemaPtrs[i] = bridge.getArrowSchemaPointer(i);
      }
      int rows = bridge.numRows();
      System.out.println("[NativeIcebergReader] 读取一批: " + rows + " 行, " + n + " 列");
      return rows;
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] readNextBatch 失败: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  public void releaseBatch() {
    if (bridge != null) bridge.releaseBatch();
  }

  public void close() {
    if (bridge != null) {
      try { bridge.close(); } catch (IOException e) { e.printStackTrace(); }
    }
  }

  private static TableConfig parseConfig(String json) throws Exception {
    return new ObjectMapper().readValue(json, TableConfig.class);
  }

  public static class TableConfig {
    public String catalogType;          // "hadoop" / "hive" / "rest" / "glue"
    public Map<String, String> catalogProps; // warehouse, type, uri, fs.*, s3.*, io-impl ...
    public String tableId;              // "db.table" (Catalog 模式) 或 "db/table" (路径模式)
    public String[] columns;
    public String filter;
  }
}
