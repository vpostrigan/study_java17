package search4.spark.tasks;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import search4.aws.AwsConfig;

import static org.apache.spark.sql.functions.col;

public class JobS3ParquetToCsvFile {
    public static final String NAME = "SparkJob_S3ParquetToCsvFile";

    public static void main(String[] args) {

        SparkSession spark = SparkSession
                .builder()
                .appName(NAME)
                .config("spark.master", "local[*]")
                .getOrCreate();

        // spark.sparkContext().hadoopConfiguration().set("fs.s3.impl", "org.apache.hadoop.fs.s3native.NativeS3FileSystem");
        spark.sparkContext().hadoopConfiguration().set("fs.s3a.access.key", AwsConfig.S3Account.S3_ACCOUNT.getAccessKey());
        spark.sparkContext().hadoopConfiguration().set("fs.s3a.secret.key", AwsConfig.S3Account.S3_ACCOUNT.getSecretAccessKey());
        spark.sparkContext().hadoopConfiguration().set("fs.s3a.awsAccessKeyId", AwsConfig.S3Account.S3_ACCOUNT.getAccessKey());
        spark.sparkContext().hadoopConfiguration().set("fs.s3a.awsSecretAccessKey", AwsConfig.S3Account.S3_ACCOUNT.getSecretAccessKey());

        {
            String url = "s3a://db_bucket/company_id_to_companies";
            Dataset<Row> parquetFileDF = spark.read().parquet(url);
            parquetFileDF.show(10);
            parquetFileDF
                    .select(col("companyid"), col("company_id"), col("domain"),
                            col("name"), col("state"), col("city"), col("address"))
                    .write().format("csv").save("output.csv");
        }
        {
            String url = "s3a://db_bucket/companies_raw";
            Dataset<Row> parquetFileDF = spark.read().parquet(url);
            parquetFileDF.show(10);
            parquetFileDF
                    .write().format("csv").save("/mnt/server1/companies_raw.csv");
        }
        {
            String url = "s3a://db_bucket/contact";
            Dataset<Row> parquetFileDF = spark.read().parquet(url);
            parquetFileDF.show(10);
            parquetFileDF
                    .write().format("csv").save("/mnt/server1/contact.csv");
        }
    }

}
