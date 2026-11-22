package extractor;

import org.apache.poi.ss.format.CellFormat;
import org.apache.poi.ss.usermodel.DataFormatter;

import java.util.Locale;

// Bug in new POI 6 lib
public class PoiPercentBugTest {

    public static void main(String[] args) {
        DataFormatter formatter = new DataFormatter(Locale.US);

        int value = 11831000;

        System.out.println(formatter.formatRawCellContents(value, -1, "#,##0,_);(#,##0,)"));
        System.out.println(formatter.formatRawCellContents(value, -1, "#,##0,_);\\(#,##0,\\)"));
        System.out.println(formatter.formatRawCellContents(value, -1, "# ##0 _);(# ##0 )"));


        CellFormat cf = CellFormat.getInstance(Locale.US, "#,##0,_);(#,##0,)");
        System.out.println(cf.apply(11831000).text);  // Результат: "11,831 "
        System.out.println(cf.apply(-11831000).text); // Результат: "(11,831)"
    }

}
