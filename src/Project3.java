//***************************************************************
//
//  Developer:    David Mehoves
//
//  Project #:    3
//
//  File Name:    Project3.java
//
//  Course:       COSC-3365 - Distributed Databases Using Hadoop 
//
//  Due Date:     02/28/2026
//
//  Instructor:   Prof. Fred Kumi 
//
//  Description:  Making your WordCount job configurable from the
//                command line
//
//***************************************************************

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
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

public class Project3 extends Configured implements Tool
{
	//***************************************************************
    //
    //  Method:       main
    // 
    //  Description:  The main method of the program
    //
    //  Parameters:   String array
    //
    //  Returns:      N/A 
    //
    //**************************************************************
    public static void main(String[] args) throws Exception
	{
    	Project3 driverObject = new Project3();
    	int exitCode = ToolRunner.run(driverObject, args);
    	System.exit(exitCode);
    	
    	// int exitCode = ToolRunner.run(new WordCount(), args);
        // System.exit(exitCode);
    }
	
	//***************************************************************
    //
    //  Method:       run
    // 
    //  Description:  Overridden run method
    //
    //  Parameters:   String array
    //
    //  Returns:      A primitive integer 
    //
    //**************************************************************
	@Override
    public int run(String[] args) throws Exception
	{
	    // The Job class allows users to configure various
		// parameters of a MapReduce job.
        Job job = Job.getInstance(getConf());
        job.setJobName("WordCount");
        
        // The name of driver class
        job.setJarByClass(Project3.class);

        // Set Reducer Output Key and Value Class
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        
        // Set the name of Mapper class
        job.setMapperClass(WordCountMapper.class);
        
        // Set the name of Reducer class
        job.setReducerClass(WordCountReducer.class);

        // Set input and output locations
        Path inputFilePath = new Path(args[0]);
        Path outputFilePath = new Path(args[1]);
		
        FileInputFormat.addInputPath(job, inputFilePath);
        FileOutputFormat.setOutputPath(job, outputFilePath);
		
        return job.waitForCompletion(true) ? 0 : 1;
		
		// Or written expanded
		// boolean status = job.waitForCompletion(true);
		// if (status)
		//    return 0;
		// else
		//    return 1;
    }
	
    public static class WordCountMapper extends Mapper<LongWritable, Text, Text, IntWritable>
    {
       @Override
       public void map(LongWritable key, Text value, Context con) throws IOException, InterruptedException
       {
          String line = value.toString();
	  
	      String[] words = line.split(",");
			
	      for (String word : words)
	      {
		     Text outputKey = new Text(word.toUpperCase().trim());
		     IntWritable outputValue = new IntWritable(1);
		     con.write(outputKey, outputValue);
	      }
       }
    }

    public static class WordCountReducer extends Reducer<Text, IntWritable,Text,IntWritable>
    {
        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException
	    {
            int minCount = 0;
            Configuration config = context.getConfiguration();
            try {
                minCount = Integer.parseInt(config.get("reducer.minWordCount"));
            } catch (Exception exp) {
                // To be written
            }

            int count = 0;
            for (IntWritable value:values)
            {
                count += value.get();
            }

            if (count >= minCount)
		    {
                context.write(key, new IntWritable(count));
            }
        }
    }
}