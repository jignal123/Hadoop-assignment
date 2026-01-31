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

public class FemaleVoter {
	public static class MapVoter extends Mapper<LongWritable, Text, Text, Text>{
		public void map(LongWritable key, Text value, Context context) throws IOException,
		InterruptedException{
			String data[] = value.toString().split(",");
			
			context.write(new Text("Total Female Voters:"), new Text(data[2]));
			
		}
	}
	
	public static class ReduceVoter extends Reducer<Text, Text, Text, IntWritable>{
		public void reduce(Text key, Iterable<Text> value,Context context)throws IOException,
		InterruptedException{
			int sum = 0;
			for(Text gender: value) {
				if(gender.toString().equalsIgnoreCase("female")) {
					sum++;
				}
			}
			context.write(key, new IntWritable(sum));
		}
	}
	
	public static void main(String[] args)throws Exception {
		Configuration conf = new Configuration();
		Job job = Job.getInstance(conf, "FemaleVoters");
		
		job.setJarByClass(FemaleVoter.class);
		job.setMapperClass(MapVoter.class);
		job.setReducerClass(ReduceVoter.class);
		
		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(Text.class);
		
		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(IntWritable.class);
		
		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);
		
		Path outputpath = new Path(args[1]);
		FileInputFormat.addInputPath(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, outputpath);
		
		outputpath.getFileSystem(conf).delete(outputpath, true);
		System.exit(job.waitForCompletion(true) ? 0 : 1);
	}
}
