import java.io.File;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.*;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

/**
 * 为 C 端到端测试创建测试用 Iceberg 表.
 * 运行后会打印 JSON 配置到 stdout, 供 C 程序读取.
 */
public class SetupTestTable {
  public static void main(String[] args) throws Exception {
    String warehouse = args.length > 0 ? args[0] : "/tmp/iceberg-warehouse-e2e";
    new File(warehouse).mkdirs();
    System.err.println("warehouse: " + warehouse);

    Schema schema = new Schema(
        Types.NestedField.required(1, "id", Types.IntegerType.get()),
        Types.NestedField.optional(2, "name", Types.StringType.get()));

    HadoopTables tables = new HadoopTables();
    // 如果已存在则删除重建
    String tablePath = warehouse + "/default/test_table";
    if (tables.exists(tablePath)) {
      tables.dropTable(tablePath);
    }

    Table table = tables.create(
        schema,
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        Map.of("write.format.default", "parquet"),
        tablePath);

    // 写 Parquet 文件
    File parquetFile = File.createTempFile("test", ".parquet", new File(warehouse));
    parquetFile.delete();

    List<Record> records = List.of(
        createRecord(schema, 1, "alice"),
        createRecord(schema, 2, "bob"),
        createRecord(schema, 3, "carol"));

    FileAppender<Record> appender = Parquet.write(
        org.apache.iceberg.Files.localOutput(parquetFile))
        .schema(schema)
        .createWriterFunc(GenericParquetWriter::create)
        .build();
    appender.addAll(records);
    appender.close();

    DataFile dataFile = DataFiles.builder(table.spec())
        .withInputFile(org.apache.iceberg.Files.localInput(parquetFile))
        .withRecordCount(records.size())
        .withFormat(FileFormat.PARQUET)
        .build();
    table.newAppend().appendFile(dataFile).commit();

    // 输出 JSON 配置到 stdout (格式与 NativeIcebergReader.TableConfig 对应)
    // 注意: tableId 中的 namespace 用 "/" 分隔, 不是 "." (HadoopTables 的文件路径格式)
    String json = String.format(
        "{\"catalogProps\":{\"warehouse\":\"%s\"}," +
        "\"tableId\":\"default/test_table\"}",
        warehouse);
    System.out.println(json);
    System.err.println("Table created: default/test_table");
    System.err.println("Config: " + json);
  }

  private static Record createRecord(Schema schema, int id, String name) {
    Record rec = GenericRecord.create(schema);
    rec.setField("id", id);
    rec.setField("name", name);
    return rec;
  }
}
