package search4.spark.tasks;

import org.apache.spark.sql.SparkSession;

public class Job13949 {

    public static final String NAME = "SparkJob13949";

    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: Job13949 <inputFile> <outputFile>");
            System.exit(1);
        }

        SparkSession spark = SparkSession
                .builder()
                .appName("SparkJob13949")
                .getOrCreate();

    }
}
