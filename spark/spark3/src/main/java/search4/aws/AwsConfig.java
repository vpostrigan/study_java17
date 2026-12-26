package search4.aws;

public class AwsConfig {

    public enum Ec2Key {
        KEY1("key1-nvirginia");

        final String keyName;

        Ec2Key(String keyName) {
            this.keyName = keyName;
        }

        public String getKeyName() {
            return keyName;
        }
    }

    public enum S3Account {
        S3_ACCOUNT("AKIA...", "abc..xyz");

        final String accessKey;
        final String secretAccessKey;

        S3Account(String accessKey, String secretAccessKey) {
            this.accessKey = accessKey;
            this.secretAccessKey = secretAccessKey;
        }

        public String getAccessKey() {
            return accessKey;
        }

        public String getSecretAccessKey() {
            return secretAccessKey;
        }
    }

    public enum Ec2Server {
        m4_xlarge("m4.xlarge"),
        m5_xlarge("m5.xlarge"),
        r5_xlarge("r5.xlarge"),
        r4_xlarge("r4.xlarge"),
        c4_2xlarge("c4.2xlarge"),
        c5_2xlarge("c5.2xlarge");

        final String ec2TypeName;

        Ec2Server(String ec2TypeName) {
            this.ec2TypeName = ec2TypeName;
        }

        public String getEc2TypeName() {
            return ec2TypeName;
        }
    }

}
