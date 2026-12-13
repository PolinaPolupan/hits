
import java.io.IOException;
import java.io.BufferedReader;
import java.io.InputStreamReader;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class HITS {
  public static class AuthorityMapper
      extends Mapper<Object, Text, Text, Text> {

    public void map(Object key, Text value, Context context)
        throws IOException, InterruptedException {

      String[] fields = value.toString().split("\t", -1);

      String id = fields[0];
      String outgoing = fields[1];
      String hub = fields[2];
      String authority = fields[3];

      context.write(
          new Text(id),
          new Text("NODE|" + outgoing + "|" + hub + "|" + authority));

      if (!outgoing.isEmpty()) {
        for (String neighbor : outgoing.split(",")) {
          context.write(
              new Text(neighbor),
              new Text("HUB|" + hub));
        }
      }
    }
  }

  public static class AuthorityReducer
      extends Reducer<Text, Text, Text, Text> {

    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {

      String outgoing = "";
      String hub = "";
      double authority = 0.0;

      for (Text value : values) {
        String[] fields = value.toString().split("\\|", -1);

        if (fields[0].equals("NODE")) {
          outgoing = fields[1];
          hub = fields[2];

        } else if (fields[0].equals("HUB")) {
          authority += Double.parseDouble(fields[1]);
        }
      }

      context.write(
          key,
          new Text(outgoing + "\t" + hub + "\t" + authority));
    }
  }

  public static class ReverseMapper
      extends Mapper<Object, Text, Text, Text> {

    public void map(Object key, Text value, Context context)
        throws IOException, InterruptedException {

      String[] fields = value.toString().split("\t", -1);

      String id = fields[0];
      String outgoing = fields[1];
      String hub = fields[2];
      String authority = fields[3];

      context.write(
          new Text(id),
          new Text("NODE|" + outgoing + "|" + hub + "|" + authority));

      if (!outgoing.isEmpty()) {
        for (String neighbor : outgoing.split(",")) {
          context.write(
              new Text(neighbor),
              new Text("EDGE|" + id));
        }
      }
    }
  }

  public static class ReverseReducer
      extends Reducer<Text, Text, Text, Text> {

    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {

      String outgoing = "";
      String hub = "";
      String authority = "";

      StringBuilder incoming = new StringBuilder();

      for (Text value : values) {
        String[] fields = value.toString().split("\\|", -1);

        if (fields[0].equals("NODE")) {
          outgoing = fields[1];
          hub = fields[2];
          authority = fields[3];

        } else if (fields[0].equals("EDGE")) {

          if (incoming.length() > 0) {
            incoming.append(",");
          }

          incoming.append(fields[1]);
        }
      }

      context.write(
          key,
          new Text(
              outgoing + "\t" +
              incoming + "\t" +
              hub + "\t" +
              authority));
    }
  }

  public static class HubMapper
      extends Mapper<Object, Text, Text, Text> {

    public void map(Object key, Text value, Context context)
        throws IOException, InterruptedException {

      String[] fields = value.toString().split("\t", -1);

      String id = fields[0];
      String outgoing = fields[1];
      String incoming = fields[2];
      String hub = fields[3];
      String authority = fields[4];

      context.write(
          new Text(id),
          new Text(
              "NODE|" + outgoing + "|" + incoming + "|" +
              hub + "|" + authority));

      if (!incoming.isEmpty()) {
        for (String neighbor : incoming.split(",")) {
          context.write(
              new Text(neighbor),
              new Text("AUTH|" + authority));
        }
      }
    }
  }

  public static class HubReducer
      extends Reducer<Text, Text, Text, Text> {

    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {

      String outgoing = "";
      String incoming = "";
      String authority = "";
      double hub = 0.0;

      for (Text value : values) {
        String[] fields = value.toString().split("\\|", -1);

        if (fields[0].equals("NODE")) {
          outgoing = fields[1];
          incoming = fields[2];
          authority = fields[4];

        } else if (fields[0].equals("AUTH")) {
          hub += Double.parseDouble(fields[1]);
        }
      }

      context.write(
          key,
          new Text(
              outgoing + "\t" + incoming + "\t" +
              hub + "\t" + authority));
    }
  }

  public static class SumMapper
      extends Mapper<Object, Text, Text, Text> {

    public void map(Object key, Text value, Context context)
        throws IOException, InterruptedException {

      String[] fields = value.toString().split("\t", -1);

      double hub = Double.parseDouble(fields[3]);
      double authority = Double.parseDouble(fields[4]);

      context.write(
          new Text("SUM"),
          new Text(
              (hub * hub) + "\t" +
              (authority * authority)));
    }
  }

  public static class SumReducer
      extends Reducer<Text, Text, Text, Text> {

    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {

      double hub_sum = 0.0;
      double authority_sum = 0.0;

      for (Text value : values) {
        String[] fields = value.toString().split("\t", -1);

        hub_sum += Double.parseDouble(fields[0]);
        authority_sum += Double.parseDouble(fields[1]);
      }

      context.write(
          new Text("SUM"),
          new Text(hub_sum + "\t" + authority_sum));
    }
  }

  public static class NormalizeMapper
      extends Mapper<Object, Text, Text, Text> {

    public void map(Object key, Text value, Context context)
        throws IOException, InterruptedException {

      String[] fields = value.toString().split("\t", -1);

      context.write(
          new Text(fields[0]),
          new Text(value.toString().substring(fields[0].length() + 1)));
    }
  }

  public static class NormalizeReducer
      extends Reducer<Text, Text, Text, Text> {

    double hub_norm;
    double authority_norm;

    protected void setup(Context context)
        throws IOException, InterruptedException {

      hub_norm = context.getConfiguration()
          .getDouble("hub_norm", 1.0);

      authority_norm = context.getConfiguration()
          .getDouble("authority_norm", 1.0);
    }

    public void reduce(Text key, Iterable<Text> values, Context context)
        throws IOException, InterruptedException {

      for (Text value : values) {
        String[] fields = value.toString().split("\t", -1);

        String outgoing = fields[0];
        double hub = Double.parseDouble(fields[2]);
        double authority = Double.parseDouble(fields[3]);

        if (hub_norm != 0.0) {
          hub /= hub_norm;
        }

        if (authority_norm != 0.0) {
          authority /= authority_norm;
        }

        context.write(
            key,
            new Text(outgoing + "\t" + hub + "\t" + authority));
      }
    }
  }

  public static void main(String[] args) throws Exception {

    if (args.length < 1) {
      System.err.println("Usage: HITS <input_path>");
      System.exit(1);
    }

    Configuration conf = new Configuration();

    int iterations = 5;
    String input = args[0];

    String base = "/user/polina/hits/iterations/";

    for (int i = 1; i <= iterations; i++) {

      String authority_output = base + "authority_" + i;
      String reverse_output = base + "reverse_" + i;
      String hub_output = base + "hub_" + i;
      String sum_output = base + "sum_" + i;
      String normalized_output = base + "normalized_" + i;

      Job authority_job =
          Job.getInstance(conf, "HITS Authority " + i);

      authority_job.setJarByClass(HITS.class);
      authority_job.setMapperClass(AuthorityMapper.class);
      authority_job.setReducerClass(AuthorityReducer.class);

      authority_job.setOutputKeyClass(Text.class);
      authority_job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(
          authority_job, new Path(input));

      FileOutputFormat.setOutputPath(
          authority_job, new Path(authority_output));

      if (!authority_job.waitForCompletion(true)) {
        System.exit(1);
      }

      Job reverse_job =
          Job.getInstance(conf, "HITS Reverse " + i);

      reverse_job.setJarByClass(HITS.class);
      reverse_job.setMapperClass(ReverseMapper.class);
      reverse_job.setReducerClass(ReverseReducer.class);

      reverse_job.setOutputKeyClass(Text.class);
      reverse_job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(
          reverse_job, new Path(authority_output));

      FileOutputFormat.setOutputPath(
          reverse_job, new Path(reverse_output));

      if (!reverse_job.waitForCompletion(true)) {
        System.exit(1);
      }

      Job hub_job =
          Job.getInstance(conf, "HITS Hub " + i);

      hub_job.setJarByClass(HITS.class);
      hub_job.setMapperClass(HubMapper.class);
      hub_job.setReducerClass(HubReducer.class);

      hub_job.setOutputKeyClass(Text.class);
      hub_job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(
          hub_job, new Path(reverse_output));

      FileOutputFormat.setOutputPath(
          hub_job, new Path(hub_output));

      if (!hub_job.waitForCompletion(true)) {
        System.exit(1);
      }

      Job sum_job =
          Job.getInstance(conf, "HITS Sum " + i);

      sum_job.setJarByClass(HITS.class);
      sum_job.setMapperClass(SumMapper.class);
      sum_job.setReducerClass(SumReducer.class);

      sum_job.setOutputKeyClass(Text.class);
      sum_job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(
          sum_job, new Path(hub_output));

      FileOutputFormat.setOutputPath(
          sum_job, new Path(sum_output));

      if (!sum_job.waitForCompletion(true)) {
        System.exit(1);
      }

      Path sum_file =
          new Path(sum_output + "/part-r-00000");

      FileSystem fs = sum_file.getFileSystem(conf);

      BufferedReader reader =
          new BufferedReader(
              new InputStreamReader(fs.open(sum_file)));

      String[] sums = reader.readLine().split("\t", -1);

      reader.close();

      double hub_norm =
          Math.sqrt(Double.parseDouble(sums[1]));

      double authority_norm =
          Math.sqrt(Double.parseDouble(sums[2]));

      Configuration normalize_conf =
          new Configuration(conf);

      normalize_conf.setDouble("hub_norm", hub_norm);
      normalize_conf.setDouble("authority_norm", authority_norm);

      Job normalize_job =
          Job.getInstance(normalize_conf, "HITS Normalize " + i);

      normalize_job.setJarByClass(HITS.class);
      normalize_job.setMapperClass(NormalizeMapper.class);
      normalize_job.setReducerClass(NormalizeReducer.class);

      normalize_job.setOutputKeyClass(Text.class);
      normalize_job.setOutputValueClass(Text.class);

      FileInputFormat.addInputPath(
          normalize_job, new Path(hub_output));

      FileOutputFormat.setOutputPath(
          normalize_job, new Path(normalized_output));

      if (!normalize_job.waitForCompletion(true)) {
        System.exit(1);
      }

      input = normalized_output;

      System.out.println("Completed iteration " + i);
    }
  }
}

