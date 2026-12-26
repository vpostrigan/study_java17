package search4.spark.tasks;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;

public class JobParquetFileToCsvFile {
    public static final String NAME = "SparkJob_ParquetFileToCsvFile";

    public static void main(String[] args) {

        SparkSession spark = SparkSession
                .builder()
                .appName(NAME)
                .config("spark.master", "local[*]")
                .getOrCreate();

        String url = "/mnt/server2/sparkTasks/update_csv";
        Dataset<Row> parquetFileDF = spark.read().parquet(url);
        parquetFileDF.show(10);
        parquetFileDF = parquetFileDF.coalesce(1);
        parquetFileDF
                .select(col("companyid"), col("company_id"), col("domain"),
                        col("name"), col("state"), col("city"), col("address"))
                .write().format("csv").save("/mnt/server1/output.csv");
    }

}
