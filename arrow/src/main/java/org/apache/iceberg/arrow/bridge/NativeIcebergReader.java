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
import java.util.Map;
import org.apache.iceberg.Table;

/**
 * JNI 入口类 — C/C++ 通过 JNI 调用此类的方法来读取 Iceberg 表.
 *
 * <p>调用顺序:
 *
 * <ol>
 *   <li>C 侧调 {@link #openTable(String)} 打开表, 传入 JSON 配置
 *   <li>C 侧调 {@link #readNextBatch(long[], long[])} 读取一批, 获取 ArrowArray / ArrowSchema 指针
 *   <li>C 侧用返回的指针做 Arrow C Data Interface import
 *   <li>C 侧调 {@link #releaseBatch()} 释放当前批次
 *   <li>重复 2-4 直到 readNextBatch 返回 0
 *   <li>C 侧调 {@link #close()} 关闭读取器
 * </ol>
 */
public class NativeIcebergReader {

  private IcebergArrowBridge bridge;

  /** C 侧调用: 打开 Iceberg 表. configJson 包含 warehouse, tableId. */
  public int openTable(String configJson) {
    try {
      TableConfig config = parseConfig(configJson);
      // 直接用 HadoopTables 加载表 (不依赖 hadoop-common, 适合 JNI 调用)
      String warehouse = config.catalogProps.get("warehouse");
      String tablePath = warehouse + "/" + config.tableId;
      org.apache.iceberg.hadoop.HadoopTables tables = new org.apache.iceberg.hadoop.HadoopTables();
      Table table = tables.load(tablePath);

      bridge = new IcebergArrowBridge();
      bridge.openTable(table, null); // null = 读取全部列
      System.out.println("[NativeIcebergReader] 表已打开: " + config.tableId);
      return 0;
    } catch (Exception e) {
      System.err.println("[NativeIcebergReader] openTable 失败: " + e.getMessage());
      e.printStackTrace();
      return -1;
    }
  }

  /**
   * C 侧调用: 读取下一批数据.
   *
   * @param arrayPtrs 输出: 将被填入 ArrowArray* 原生指针值 (C 侧强转为 ArrowArray*)
   * @param schemaPtrs 输出: 将被填入 ArrowSchema* 原生指针值 (C 侧强转为 ArrowSchema*)
   * @return 行数 (&gt;0 有效, 0 无更多数据, -1 错误)
   */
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

  /** C 侧调用: 释放当前批次资源 */
  public void releaseBatch() {
    if (bridge != null) {
      bridge.releaseBatch();
    }
  }

  /** C 侧调用: 关闭读取器 */
  public void close() {
    if (bridge != null) {
      try {
        bridge.close();
      } catch (IOException e) {
        e.printStackTrace();
      }
    }
  }

  // ---- 内部辅助 ----

  private static TableConfig parseConfig(String json) throws Exception {
    return new ObjectMapper().readValue(json, TableConfig.class);
  }

  /** JSON 配置对应的 POJO */
  public static class TableConfig {
    public String catalogType;
    public Map<String, String> catalogProps;
    public String tableId;
    public String[] columns;
    public String filter;
  }
}
