import java.io.IOException;
import java.util.*;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

// Average rating per group, then prints the top 20 groups that have at least 50 records.
// Usage: hadoop jar hw1.jar GroupAverage <food|movies> <input> <output>
//   food   = Amazon Fine Food Reviews (group by ProductId, average Score)
//   movies = Movies Dataset ratings.csv (group by movieId, average rating)
public class GroupAverage {

    public static class AvgMapper extends Mapper<LongWritable, Text, Text, Text> {
        private int groupColumn;
        private int ratingColumn;

        protected void setup(Context context) {
            if (context.getConfiguration().get("dataset").equals("food")) {
                groupColumn = 1;    // Id,ProductId,UserId,ProfileName,...,Score,...
                ratingColumn = 6;
            } else {
                groupColumn = 1;    // userId,movieId,rating,timestamp
                ratingColumn = 2;
            }
        }

        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            // only the first few columns are needed, so stop reading after the rating column
            List<String> f = firstColumns(value.toString(), ratingColumn + 1);
            if (f.size() <= ratingColumn) {
                return;
            }
            try {
                double rating = Double.parseDouble(f.get(ratingColumn).trim());
                context.write(new Text(f.get(groupColumn).trim()), new Text(rating + ",1"));
            } catch (NumberFormatException e) {
                // header line or a broken row: skip it
            }
        }

        // splits a csv line on commas (commas inside "quotes" don't count), first n columns only
        private List<String> firstColumns(String line, int n) {
            List<String> cols = new ArrayList<>();
            StringBuilder current = new StringBuilder();
            boolean inQuotes = false;
            for (int i = 0; i < line.length() && cols.size() < n; i++) {
                char c = line.charAt(i);
                if (c == '"') {
                    inQuotes = !inQuotes;
                } else if (c == ',' && !inQuotes) {
                    cols.add(current.toString());
                    current = new StringBuilder();
                } else {
                    current.append(c);
                }
            }
            if (cols.size() < n) {
                cols.add(current.toString());
            }
            return cols;
        }
    }

    // values look like "sum,count". Adds them up and gives back "sum,count".
    // (We can't average in the combiner, an average of averages would be wrong.)
    public static class SumCombiner extends Reducer<Text, Text, Text, Text> {
        public void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            double sum = 0;
            long count = 0;
            for (Text v : values) {
                String[] p = v.toString().split(",");
                sum += Double.parseDouble(p[0]);
                count += Long.parseLong(p[1]);
            }
            context.write(key, new Text(sum + "," + count));
        }
    }

    static class Group {
        String id;
        double avg;
        long count;
    }

    public static class AvgReducer extends Reducer<Text, Text, Text, Text> {
        private List<Group> groups = new ArrayList<>();

        public void reduce(Text key, Iterable<Text> values, Context context) {
            double sum = 0;
            long count = 0;
            for (Text v : values) {
                String[] p = v.toString().split(",");
                sum += Double.parseDouble(p[0]);
                count += Long.parseLong(p[1]);
            }
            if (count >= 50) {
                Group g = new Group();
                g.id = key.toString();
                g.avg = sum / count;
                g.count = count;
                groups.add(g);
            }
        }

        // after all groups are done: sort by average (highest first) and write the top 20
        protected void cleanup(Context context) throws IOException, InterruptedException {
            // highest average first; if two are equal, the one with more records first
            groups.sort((a, b) -> {
                if (a.avg != b.avg) {
                    return Double.compare(b.avg, a.avg);
                }
                return Long.compare(b.count, a.count);
            });
            for (int i = 0; i < 20 && i < groups.size(); i++) {
                Group g = groups.get(i);
                context.write(new Text(g.id), new Text(String.format("%.4f\t%d", g.avg, g.count)));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        conf.set("dataset", args[0]);
        Job job = Job.getInstance(conf, "group average");
        job.setJarByClass(GroupAverage.class);
        job.setMapperClass(AvgMapper.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(AvgReducer.class);
        job.setNumReduceTasks(1);       // one reducer, so the top 20 is global
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[1]));
        FileOutputFormat.setOutputPath(job, new Path(args[2]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
