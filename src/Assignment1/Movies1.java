package Assignment1;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class Movies1 {
	public static class MapMovies extends Mapper<LongWritable, Text, Text, Text >{
		private boolean isheader = false;
		public void map(LongWritable key, Text value, Context context)throws IOException,
		InterruptedException{
			String line = value.toString();
			if(!isheader) {
				isheader = true;
				if(line.toLowerCase().contains("genres") && line.toLowerCase().contains("production_companies")) {
					return;
				}
			}
			
			String data[] = line.split(",");
			if(data[0].toLowerCase().contains("comedy")) {
				context.write(new Text(data[2]), new Text(data[0]));
			}
		}
	}
	
	public static class ReduceMovies extends Reducer<Text, Text, Text, Text>{
		public void reduce(Text key,Iterable<Text> value,Context context)throws IOException,
		InterruptedException{
			for(Text val : value) {
				context.write(key, val);
			}
		}
	}
	
	public static void main(String[] args)throws Exception {
		Configuration conf = new Configuration();
		Job job = Job.getInstance(conf, "Comedy Movies");
		
		job.setJarByClass(Movies1.class);
		job.setMapperClass(MapMovies.class);
		job.setReducerClass(ReduceMovies.class);
		
		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(Text.class);
		
		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(Text.class);
		
		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);
		
		Path outputpath = new Path(args[1]);
		FileInputFormat.addInputPath(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, outputpath);
		
		outputpath.getFileSystem(conf).delete(outputpath, true);
		System.exit(job.waitForCompletion(true) ? 0 : 1);
	}
}
