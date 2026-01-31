package Assignment1;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class MinTemp {
	public static class MapYear extends Mapper<LongWritable, Text, Text, Text>
	{
		public void map(LongWritable key,Text value,Context context)throws IOException,InterruptedException
		{
			String data[] = value.toString().split(",");
			context.write(new Text(data[0]), new Text(data[1]));
		}
	}
	public static class ReduceYear extends Reducer<Text, Text, Text, IntWritable>{
		public void reduce(Text key,Iterable<Text> values, Context context)
				throws IOException,InterruptedException{
			int min = 100;
			for(Text val: values) {
				int va = Integer.parseInt(val.toString());
				if(min > va) {
					min = va;
				}
			}
			context.write(key, new IntWritable(min));
		}
	}
	public static void main(String[] args)throws Exception {
		Configuration conf = new Configuration();
		Job myjob = Job.getInstance(conf, "YearTemp");
		
		myjob.setJarByClass(MinTemp.class);
		myjob.setMapperClass(MapYear.class);
		myjob.setReducerClass(ReduceYear.class);
		
		myjob.setMapOutputKeyClass(Text.class);
		myjob.setMapOutputValueClass(Text.class);
		
		myjob.setOutputKeyClass(Text.class);
		myjob.setOutputValueClass(IntWritable.class);
		
		myjob.setInputFormatClass(TextInputFormat.class);
		myjob.setOutputFormatClass(TextOutputFormat.class);
		
		Path outptpath = new Path(args[1]);
		FileInputFormat.addInputPath(myjob, new Path(args[0]));
		FileOutputFormat.setOutputPath(myjob, outptpath);
		
		outptpath.getFileSystem(conf).delete(outptpath, true);
		System.exit(myjob.waitForCompletion(true) ? 0 : 1);
	}
}
