import java.io.*;
import java.util.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

// Counts bigrams (pairs of neighbouring words) in the books.
// Usage: hadoop jar hw1.jar BigramCount <input> <output> [stopwords file]
public class BigramCount {

    public static class BigramMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private final IntWritable one = new IntWritable(1);
        private final Text bigram = new Text();
        private final Set<String> stopwords = new HashSet<>();

        // runs once per mapper: load the stopwords (only if a file was given)
        protected void setup(Context context) throws IOException {
            Configuration conf = context.getConfiguration();
            String file = conf.get("stopwords");
            if (file == null) {
                return;
            }
            Path path = new Path(file);
            FileSystem fs = path.getFileSystem(conf);
            BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(path)));
            String line;
            while ((line = reader.readLine()) != null) {
                stopwords.add(line.trim().toLowerCase());
            }
            reader.close();
        }

        // called once for every LINE of the books, so bigrams never cross a line break
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().toLowerCase();
            line = line.replace('’', '\'');                  // curly ' -> normal '
            line = line.replaceAll("[^\\p{L}\\p{N}']", " ");      // punctuation -> space (keeps don't)
            String[] words = line.trim().split("\\s+");

            for (int i = 0; i < words.length - 1; i++) {
                // remove quote marks at the start/end of a word ('hello' -> hello)
                String w1 = words[i].replaceAll("^'+|'+$", "");
                String w2 = words[i + 1].replaceAll("^'+|'+$", "");
                if (w1.isEmpty() || w2.isEmpty()) {
                    continue;
                }
                if (stopwords.contains(w1) || stopwords.contains(w2)) {
                    continue;
                }
                bigram.set(w1 + " " + w2);
                context.write(bigram, one);
            }
        }
    }

    // adds up the counts. Used as the combiner AND the reducer.
    public static class SumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) {
                sum += v.get();
            }
            context.write(key, new IntWritable(sum));
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        if (args.length == 3) {
            conf.set("stopwords", args[2]);
        }
        Job job = Job.getInstance(conf, "bigram count");
        job.setJarByClass(BigramCount.class);
        job.setMapperClass(BigramMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
