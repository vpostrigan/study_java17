package search4.aws;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.emr.EmrClient;
import software.amazon.awssdk.services.emr.model.Application;
import software.amazon.awssdk.services.emr.model.InstanceFleetConfig;
import software.amazon.awssdk.services.emr.model.InstanceFleetType;
import software.amazon.awssdk.services.emr.model.InstanceTypeConfig;
import software.amazon.awssdk.services.emr.model.JobFlowInstancesConfig;
import software.amazon.awssdk.services.emr.model.RunJobFlowRequest;
import software.amazon.awssdk.services.emr.model.RunJobFlowResponse;
import software.amazon.awssdk.services.emr.model.StepConfig;
import software.amazon.awssdk.services.emr.model.Tag;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;

/**
 * https://medium.com/big-data-on-amazon-elastic-mapreduce/run-a-spark-job-within-amazon-emr-in-15-minutes-68b02af1ae16
 *
 * https://docs.aws.amazon.com/emr/latest/ManagementGuide/calling-emr-with-java-sdk.html
 * $ aws iam list-roles | grep EMR
 * // create
 * $ aws emr create-default-roles  --region us-east-2
 */
public abstract class AbstractEmrConfig {

    protected AwsConfig.S3Account s3Account;

    protected String masterFleetName;
    protected List<InstanceType> masterFleet;
    protected Integer master_targetSpotCapacity;
    protected Integer master_targetOnDemandCapacity;

    protected String coreFleetName;
    protected List<InstanceType> coreFleet;
    protected Integer core_targetSpotCapacity;
    protected Integer core_targetOnDemandCapacity;

    protected String taskFleetName;
    protected List<InstanceType> taskFleet;
    protected Integer task_targetSpotCapacity;
    protected Integer task_targetOnDemandCapacity;

    protected String ec2KeyName;
    protected Boolean keepJobFlowAliveWhenNoSteps;
    protected Tag[] tags;
    protected String taskName;
    protected Collection<Application> applications;
    protected String releaseLabel;
    protected String logUri;
    protected Collection<StepConfig> steps;

    protected Region region;

    public static class InstanceType {
        Double bidPriceAsPercentageOfOnDemandPrice = 100.0;
        AwsConfig.Ec2Server ec2Server;
        int weightedCapacity;

        public InstanceType(AwsConfig.Ec2Server ec2Server, int weightedCapacity) {
            this.ec2Server = ec2Server;
            this.weightedCapacity = weightedCapacity;
        }

        public InstanceTypeConfig getInstanceTypeConfig() {
            return InstanceTypeConfig.builder()
                    .bidPriceAsPercentageOfOnDemandPrice(bidPriceAsPercentageOfOnDemandPrice)
                    .instanceType(ec2Server.getEc2TypeName())
                    .weightedCapacity(weightedCapacity)
                    .build();
        }
    }

    public RunJobFlowResponse createCluster() {
        // https://docs.aws.amazon.com/sdk-for-java/v2/developer-guide/credentials.html

        AwsBasicCredentials awsCreds = AwsBasicCredentials.create(
                s3Account.getAccessKey(),
                s3Account.getSecretAccessKey());

        // Master
        InstanceFleetConfig masterFleet = InstanceFleetConfig.builder()
                .name(masterFleetName)
                .instanceFleetType(InstanceFleetType.MASTER)
                .instanceTypeConfigs(
                        this.masterFleet.stream()
                                .map(InstanceType::getInstanceTypeConfig)
                                .collect(Collectors.toList()))
                .targetSpotCapacity(master_targetSpotCapacity)
                .targetOnDemandCapacity(master_targetOnDemandCapacity)
                .build();
        // Core
        InstanceFleetConfig coreFleet = InstanceFleetConfig.builder()
                .name(coreFleetName)
                .instanceFleetType(InstanceFleetType.CORE)
                .instanceTypeConfigs(
                        this.coreFleet.stream()
                                .map(InstanceType::getInstanceTypeConfig)
                                .collect(Collectors.toList()))
                .targetOnDemandCapacity(core_targetOnDemandCapacity)
                .targetSpotCapacity(core_targetSpotCapacity)
                .build();
        // Task
        InstanceFleetConfig taskFleet = InstanceFleetConfig.builder()
                .name(taskFleetName)
                .instanceFleetType(InstanceFleetType.TASK)
                .instanceTypeConfigs(
                        this.taskFleet.stream()
                                .map(InstanceType::getInstanceTypeConfig)
                                .collect(Collectors.toList()))
                .targetOnDemandCapacity(task_targetOnDemandCapacity)
                .targetSpotCapacity(task_targetSpotCapacity)
                .build();

        JobFlowInstancesConfig flowInstancesConfig = JobFlowInstancesConfig.builder()
                .ec2KeyName(this.ec2KeyName)
                .keepJobFlowAliveWhenNoSteps(this.keepJobFlowAliveWhenNoSteps)
                .instanceFleets(Arrays.asList(
                        masterFleet,
                        coreFleet,
                        taskFleet
                ))
                //.ec2SubnetIds(System.getenv("EC2_SUBNETS_IDs").split(","))
                .build();

        RunJobFlowRequest flowRequest = RunJobFlowRequest.builder()
                .name(this.taskName)
                .tags(this.tags)
                .instances(flowInstancesConfig)
                .serviceRole("EMR_DefaultRole")
                .jobFlowRole("EMR_EC2_DefaultRole")
                .visibleToAllUsers(true)
                .applications(this.applications)
                .logUri(this.logUri)
                .steps(this.steps)
                .releaseLabel(this.releaseLabel)
                .build();

        EmrClient emr = EmrClient.builder()
                .credentialsProvider(StaticCredentialsProvider.create(awsCreds))
                .region(this.region)
                .build();
        RunJobFlowResponse response = emr.runJobFlow(flowRequest);
        System.out.println(response.toString());
        return response;
    }

    // //

    public static class AbstractEmrConfig_Basic__S3_ACCOUNT0 extends AbstractEmrConfig {

        public AbstractEmrConfig_Basic__S3_ACCOUNT0(String taskName, String logUri, Collection<StepConfig> steps) {
            this.s3Account = AwsConfig.S3Account.S3_ACCOUNT;

            this.masterFleetName = "master-fleet";
            this.masterFleet = Arrays.asList(
                    new InstanceType(AwsConfig.Ec2Server.m4_xlarge, 1),
                    new InstanceType(AwsConfig.Ec2Server.m5_xlarge, 1));
            this.master_targetSpotCapacity = 1;
            this.master_targetOnDemandCapacity = null;

            this.coreFleetName = "core-fleet";
            this.coreFleet = Arrays.asList(
                    new InstanceType(AwsConfig.Ec2Server.m4_xlarge, 1),
                    new InstanceType(AwsConfig.Ec2Server.r4_xlarge, 2),
                    new InstanceType(AwsConfig.Ec2Server.c5_2xlarge, 4));
            this.core_targetSpotCapacity = 3;
            this.core_targetOnDemandCapacity = null;

            this.taskFleetName = "task-fleet";
            this.taskFleet = Arrays.asList(
                    new InstanceType(AwsConfig.Ec2Server.m4_xlarge, 1),
                    new InstanceType(AwsConfig.Ec2Server.r5_xlarge, 2),
                    new InstanceType(AwsConfig.Ec2Server.r4_xlarge, 2),
                    new InstanceType(AwsConfig.Ec2Server.c5_2xlarge, 4),
                    new InstanceType(AwsConfig.Ec2Server.c4_2xlarge, 4));
            this.task_targetSpotCapacity = 10;
            this.task_targetOnDemandCapacity = null;

            this.ec2KeyName = AwsConfig.Ec2Key.KEY1.getKeyName();
            this.keepJobFlowAliveWhenNoSteps = true;

            this.tags = new Tag[]{
                    Tag.builder().key("Name").value(taskName).build(),
                    Tag.builder().key("Owner").value("owner1").build(),
                    Tag.builder().key("Stack").value(taskName).build()
            };
            this.taskName = taskName;

            this.applications = Arrays.asList(
                    Application.builder().name("Spark").build()
            );
            this.releaseLabel = "emr-5.30.1";

            this.region = Region.US_EAST_2;

            this.logUri = logUri;
            this.steps = steps;
        }
    }

    public static class AbstractEmrConfig_Basic__S3_ACCOUNT extends AbstractEmrConfig {

        public AbstractEmrConfig_Basic__S3_ACCOUNT(String taskName, String logUri, Collection<StepConfig> steps) {
            this.s3Account = AwsConfig.S3Account.S3_ACCOUNT;

            this.masterFleetName = "master-fleet";
            this.masterFleet = Arrays.asList(
                    new InstanceType(AwsConfig.Ec2Server.m4_xlarge, 1),
                    new InstanceType(AwsConfig.Ec2Server.m5_xlarge, 1));
            this.master_targetSpotCapacity = 1;
            this.master_targetOnDemandCapacity = null;

            this.coreFleetName = "core-fleet";
            this.coreFleet = Arrays.asList(
                    new InstanceType(AwsConfig.Ec2Server.m4_xlarge, 1),
                    new InstanceType(AwsConfig.Ec2Server.r4_xlarge, 2),
                    new InstanceType(AwsConfig.Ec2Server.c5_2xlarge, 4));
            this.core_targetSpotCapacity = 2;
            this.core_targetOnDemandCapacity = null;

            this.taskFleetName = "task-fleet";
            this.taskFleet = Arrays.asList(
                    new InstanceType(AwsConfig.Ec2Server.m4_xlarge, 1),
                    new InstanceType(AwsConfig.Ec2Server.r5_xlarge, 2),
                    new InstanceType(AwsConfig.Ec2Server.r4_xlarge, 2),
                    new InstanceType(AwsConfig.Ec2Server.c5_2xlarge, 4),
                    new InstanceType(AwsConfig.Ec2Server.c4_2xlarge, 4));
            this.task_targetSpotCapacity = 5;
            this.task_targetOnDemandCapacity = null;

            this.ec2KeyName = AwsConfig.Ec2Key.KEY1.getKeyName();
            this.keepJobFlowAliveWhenNoSteps = true;

            this.tags = new Tag[]{
                    Tag.builder().key("Name").value(taskName).build(),
                    Tag.builder().key("Owner").value("owner1").build(),
                    Tag.builder().key("Stack").value(taskName).build()
            };
            this.taskName = taskName;

            this.applications = Arrays.asList(
                    Application.builder().name("Spark").build()
            );
            this.releaseLabel = "emr-5.30.1";

            this.region = Region.US_EAST_1;

            this.logUri = logUri;
            this.steps = steps;
        }
    }

}
