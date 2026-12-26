package search4;

import search4.aws.AbstractEmrConfig;
import search4.spark.tasks.JobCheckEmrOnNewAccount;
import software.amazon.awssdk.services.emr.model.ActionOnFailure;
import software.amazon.awssdk.services.emr.model.HadoopJarStepConfig;
import software.amazon.awssdk.services.emr.model.StepConfig;

import java.util.Arrays;

public class StartSpark {

    static {
        Config.init();
    }

    public static void main(String[] args) throws Exception {
        String task = args[0];

        switch (task) {
            case "JobCheckEmrOnNewAccount":
                StepConfig step_JobCheckEmrOnNewAccount = StepConfig.builder()
                        .name(JobCheckEmrOnNewAccount.NAME)
                        .actionOnFailure(ActionOnFailure.CONTINUE)
                        .hadoopJarStep(HadoopJarStepConfig.builder()
                                .jar("command-runner.jar")
                                .args("spark-submit", "--executor-memory", "1g", "--class",
                                        JobCheckEmrOnNewAccount.class.getName(),
                                        "s3://bucket/emr/CheckEmrOnNewAccount/spark-0.0.1.jar",
                                        "s3://bucket/emr/CheckEmrOnNewAccount/input.txt",
                                        "s3://bucket/emr/CheckEmrOnNewAccount/output")
                                .build())
                        .build();
                new AbstractEmrConfig.AbstractEmrConfig_Basic__S3_ACCOUNT0(
                        "JobCheckEmrOnNewAccount",
                        "s3://bucket/emr/CheckEmrOnNewAccount",
                        Arrays.asList(step_JobCheckEmrOnNewAccount)
                ).createCluster();
                break;

            case "JobCheckEmrOnNewAccount2":
                StepConfig step_JobCheckEmrOnNewAccount2 = StepConfig.builder()
                        .name(JobCheckEmrOnNewAccount.NAME)
                        .actionOnFailure(ActionOnFailure.CONTINUE)
                        .hadoopJarStep(HadoopJarStepConfig.builder()
                                .jar("command-runner.jar")
                                .args("spark-submit", "--executor-memory", "1g", "--class",
                                        JobCheckEmrOnNewAccount.class.getName(),
                                        "s3://bucket/emr/JobCheckEmrOnNewAccount/spark-0.0.1.jar",
                                        "s3://bucket/emr/JobCheckEmrOnNewAccount/input.txt",
                                        "s3://bucket/emr/JobCheckEmrOnNewAccount/output")
                                .build())
                        .build();
                new AbstractEmrConfig.AbstractEmrConfig_Basic__S3_ACCOUNT(
                        "JobCheckEmrOnNewAccount2",
                        "s3://bucket/emr/JobCheckEmrOnNewAccount",
                        Arrays.asList(step_JobCheckEmrOnNewAccount2)
                ).createCluster();
                break;

            default:
                System.out.println("unknown task: " + task);
                break;
        }
    }

}
