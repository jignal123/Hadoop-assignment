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

public class Movies3 {
	public static class MapMov extends Mapper<LongWritable, Text, Text, IntWritable>{
		private boolean isheaderskiped = false; 
		private String regex = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";
		public void map(LongWritable key, Text value, Context context)throws IOException,
		InterruptedException{
			String data[] = value.toString().split(regex);
			if(!isheaderskiped) {
				isheaderskiped = true;
				if(data[0].toLowerCase().contains("genres")) {
					return;
				}
			}
			
			if(data[0].isEmpty()) {
				context.write(new Text("Count Blank:"), new IntWritable(1));
			}
		}
	}
	
	public static class ReduceMov extends Reducer<Text, IntWritable, Text, IntWritable>{
		public void reduce(Text key, Iterable<IntWritable> value, Context context)throws IOException,
		InterruptedException{
			int sum = 0;
			for(IntWritable val:value) {
				sum += val.get();
			}
			context.write(key, new IntWritable(sum));
		}
	}
	
	public static void main(String[] args)throws Exception {
		Configuration conf = new Configuration();
		Job job = Job.getInstance(conf, "Blank genres");
		
		job.setJarByClass(Movies3.class);
		job.setMapperClass(MapMov.class);
		job.setReducerClass(ReduceMov.class);
		
		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(IntWritable.class);
		
		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(IntWritable.class);
		
		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);
		
		Path output = new Path(args[1]);
		FileInputFormat.addInputPath(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, output);
		
		output.getFileSystem(conf).delete(output, true);
		System.exit(job.waitForCompletion(true) ? 0 : 1);
	}
}
