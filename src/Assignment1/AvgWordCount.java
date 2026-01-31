package Assignment1;

import java.io.IOException;
import java.util.StringTokenizer;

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

public class AvgWordCount {
	public static class MapWord extends Mapper<LongWritable, Text,Text, IntWritable>{
		public void map(LongWritable key, Text line, Context context) throws IOException,
		InterruptedException{
			String words = line.toString();
			StringTokenizer token = new StringTokenizer(words);
			while(token.hasMoreElements()) {
				String word = token.nextToken();
				context.write(new Text(word), new IntWritable(1));
			}
		}
	}
	
	public static class ReduceWord extends Reducer<Text, IntWritable, Text, Text>{
		private int totalwords = 0;
		private int uniquewords = 0;
		public void reduce(Text key, Iterable<IntWritable> value, Context context) throws IOException,
		InterruptedException{
			int sum = 0;
			
				for(IntWritable num: value) {
					sum+= num.get();
				}
				totalwords += sum;
				uniquewords += 1;
				String formated = String.format("%d", sum);
				context.write(key, new Text(formated));
				
		}
		
		@Override
		protected void cleanup(Context context)
				throws IOException, InterruptedException {
			// TODO Auto-generated method stub
			float avgWordCount = (float)totalwords/uniquewords;
			String formated = String.format("%.2f", avgWordCount);
			context.write(new Text("AverageCount"),new Text(formated));
		}
	}
	
	public static void main(String[] args)throws Exception {
		Configuration conf = new Configuration();
		Job job = Job.getInstance(conf, "AvgWordCount");
		
		job.setJarByClass(AvgWordCount.class);
		job.setMapperClass(MapWord.class);
		job.setReducerClass(ReduceWord.class);
		
		job.setMapOutputKeyClass(Text.class);
		job.setMapOutputValueClass(IntWritable.class);
		
		job.setOutputKeyClass(Text.class);
		job.setOutputValueClass(Text.class);
		
		job.setInputFormatClass(TextInputFormat.class);
		job.setOutputFormatClass(TextOutputFormat.class);
		
		
		Path output = new Path(args[1]);
		FileInputFormat.addInputPath(job, new Path(args[0]));
		FileOutputFormat.setOutputPath(job, output);
		
		output.getFileSystem(conf).delete(output, true);
		System.exit(job.waitForCompletion(true) ? 0 : 1);
	}
}
