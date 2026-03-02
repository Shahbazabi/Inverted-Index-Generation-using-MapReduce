import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

public class InvertedIndexMapper 
        extends Mapper<Object, Text, Text, Text> {

    private Text word = new Text();
    private Text documentId = new Text();

    @Override
    protected void map(Object key, Text value, Context context)
            throws IOException, InterruptedException {

        // Get file name as Document ID
        String fileName = ((FileSplit) context.getInputSplit())
                .getPath().getName();

        documentId.set(fileName);

        // Convert line to lowercase
        String line = value.toString().toLowerCase();

        // Remove punctuation and special characters
        line = line.replaceAll("[^a-z0-9\\s]", "");

        // Tokenize words
        StringTokenizer tokenizer = new StringTokenizer(line);

        while (tokenizer.hasMoreTokens()) {
            word.set(tokenizer.nextToken());
            context.write(word, documentId);
        }
    }
}
