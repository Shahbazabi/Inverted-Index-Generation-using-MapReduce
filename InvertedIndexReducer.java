import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class InvertedIndexReducer
        extends Reducer<Text, Text, Text, Text> {

    @Override
    protected void reduce(Text key, Iterable<Text> values,
                          Context context)
            throws IOException, InterruptedException {

        // Store unique document IDs
        Set<String> uniqueDocs = new HashSet<>();

        for (Text val : values) {
            uniqueDocs.add(val.toString());
        }

        // Format output
        StringBuilder sb = new StringBuilder();

        for (String doc : uniqueDocs) {
            sb.append(doc).append(", ");
        }

        // Remove last comma and space
        String result = sb.toString();
        if (result.endsWith(", ")) {
            result = result.substring(0, result.length() - 2);
        }

        context.write(key, new Text(result));
    }
}
