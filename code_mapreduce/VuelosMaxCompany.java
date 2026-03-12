package com.vuelos.mapreduce;

import java.io.IOException;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;

import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class VuelosMaxCompany extends Configured implements Tool {

  public static class CompanyCountMapper
      extends Mapper<LongWritable, Text, Text, IntWritable> {

    private static final IntWritable ONE = new IntWritable(1);
    private final Text outKey = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
        throws IOException, InterruptedException {

      String line = value.toString();

      // Skip header
      if (line.startsWith("MES;")) return;

      String[] parts = line.split(";", -1);
      if (parts.length < 7) return;

      String company = parts[4].trim(); // COMPANIA
      if (company.isEmpty()) return;

      outKey.set(company);
      context.write(outKey, ONE);
    }
  }

  public static class MaxCompanyReducer
      extends Reducer<Text, IntWritable, Text, IntWritable> {

    private String bestCompany = null;
    private int bestCount = -1;

    @Override
    protected void reduce(Text key, Iterable<IntWritable> values, Context context)
        throws IOException, InterruptedException {

      int sum = 0;
      for (IntWritable v : values) sum += v.get();

      if (sum > bestCount) {
        bestCount = sum;
        bestCompany = key.toString();
      }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
      if (bestCompany != null) {
        context.write(new Text(bestCompany), new IntWritable(bestCount));
      }
    }
  }

  @Override
  public int run(String[] args) throws Exception {
    if (args.length != 2) {
      System.err.println("Usage: VuelosMaxCompany <input_hdfs_path> <output_hdfs_path>");
      return 2;
    }

    Job job = Job.getInstance(getConf(), "Vuelos - Max Company by Flights");
    job.setJarByClass(VuelosMaxCompany.class);

    job.setMapperClass(CompanyCountMapper.class);
    job.setReducerClass(MaxCompanyReducer.class);
    job.setNumReduceTasks(1);

    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(IntWritable.class);

    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(IntWritable.class);

    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));

    return job.waitForCompletion(true) ? 0 : 1;
  }

  public static void main(String[] args) throws Exception {
    System.exit(ToolRunner.run(new VuelosMaxCompany(), args));
  }
}