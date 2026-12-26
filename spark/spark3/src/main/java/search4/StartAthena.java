package search4;

import search4.aws.AbstractAthenaSelect;
import search4.aws.AwsConfig;
import software.amazon.awssdk.regions.Region;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.stream.Collectors;

public class StartAthena {

    static {
        Config.init();
    }

    public static void main(String[] args) throws Exception {
        String task = args[0];

        switch (task) {
            case "SelectCompanyIds":
/*
    https://us-west-2.console.aws.amazon.com/athena/home?region=us-west-2

    SELECT * FROM "db1"."company_id_to_companies"
    WHERE "companyid" IN (1000007, 1001700, 1070471)
    limit 1000;
*/
                AbstractAthenaSelect a = new AbstractAthenaSelect("s3://test2", "company_id_to_companies",
                        AwsConfig.S3Account.S3_ACCOUNT, Region.US_EAST_1) {
                    @Override
                    protected String queryString() throws IOException {
                        List<String> ids = Files.readAllLines(new File("C:\\Users\\admin\\Desktop\\ids.csv").toPath());
                        String ids0 = ids.stream().collect(Collectors.joining(","));

                        return "SELECT \"company_id\", \"domain\", \"name\", \"state\", \"city\", \"address\", \"companyid\"\n" +
                                "FROM \"db1\".\"company_id_to_companies\"\n" +
                                "WHERE \"companyid\" IN (" + ids0 + ")\n" +
                                "limit 1000000;";
                    }
                };
                a.process();
                break;

            default:
                System.out.println("unknown task: " + task);
                break;
        }
    }

}
