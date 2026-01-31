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

public class MusicalInst {
	public static class MapReview extends Mapper<LongWritable, Text, Text, IntWritable>{
		public void map(LongWritable key,Text value,Context context)throws IOException,
		InterruptedException{
			String data[] = value.toString().split(",");
			context.write(new Text(data[0]), new IntWritable(1));
		}
	}
	
	public static class ReduceReview extends Reducer<Text, IntWritable, Text, IntWritable>{
		public void reduce(Text key,Iterable<IntWritable> value, Context context)throws IOException,
		InterruptedException{
			
			if (!key.equals(new Text("reviewerID"))){
				int sum = 0;
				for(IntWritable val:value) {
					sum+= val.get();
				}
				context.write(key, new IntWritable(sum));
			}
		}
	}
	public static void main(String[] args)throws Exception {
		Configuration conf = new Configuration();
		Job job = Job.getInstance(conf, "MusicReview");
		
		job.setJarByClass(MusicalInst.class);
		job.setMapperClass(MapReview.class);
		job.setReducerClass(ReduceReview.class);
		
		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(IntWritable.class);
		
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
