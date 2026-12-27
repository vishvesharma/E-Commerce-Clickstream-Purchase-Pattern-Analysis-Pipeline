package clickstream;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Driver: runs the four MapReduce jobs one after another on YARN.
 *
 *   Job 1 sessionization  (raw events  -> sessions)       Job 3 basket pairs   (raw events -> pairs with 1)
 *   Job 2 metrics         (sessions    -> daily + ALL)     Job 4 pair frequency (pairs      -> pair counts)
 *
 * Usage:  hadoop jar clickstream-pipeline.jar clickstream.PipelineDriver <hdfs input path> <hdfs run directory>
 *         optional -D clickstream.session.reducers=2 -D clickstream.pair.reducers=2
 *
 * The run directory must not exist yet (Hadoop refuses to overwrite job output). The driver also writes
 * <run directory>/_pipeline/job_summary.tsv with every job id, final state and counter for the export step.
 */
public class PipelineDriver extends Configured implements Tool {

    private final List<String> summary = new ArrayList<>();

    public static void main(String[] args) throws Exception {
        // JobConf (unlike a plain Configuration) also loads mapred-site.xml, where mapreduce.framework.name=yarn is set.
        System.exit(ToolRunner.run(new JobConf(), new PipelineDriver(), args));
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: hadoop jar clickstream-pipeline.jar clickstream.PipelineDriver <hdfs input> <hdfs run directory>");
            return 2;
        }
        Configuration conf = getConf();
        String framework = conf.get("mapreduce.framework.name", "local");
        if (!"yarn".equals(framework) && !conf.getBoolean("clickstream.allow.local", false)) {
            System.err.println("ERROR: mapreduce.framework.name is '" + framework + "', not 'yarn'. "
                    + "Set HADOOP_CONF_DIR to this project's conf/ directory (scripts/env.sh does this).");
            return 3;
        }
        Path input = new Path(args[0]);
        Path run = new Path(args[1]);
        FileSystem fs = run.getFileSystem(conf);
        if (fs.exists(run)) {
            System.err.println("ERROR: run directory already exists: " + run + " (choose a new one; nothing deleted)");
            return 4;
        }
        int sessionReducers = conf.getInt("clickstream.session.reducers", 2);
        int pairReducers = conf.getInt("clickstream.pair.reducers", 2);

        Path sessions = new Path(run, "job1_sessions");
        Path metrics = new Path(run, "job2_metrics");
        Path basketPairs = new Path(run, "job3_basket_pairs");
        Path pairCounts = new Path(run, "job4_pair_counts");
        summary.add("run\tframework\t" + framework);
        summary.add("run\tinput\t" + fs.makeQualified(input));
        summary.add("run\tsession_gap_ms\t" + SessionizationJob.SESSION_GAP_MS);

        Job job1 = Job.getInstance(conf, "INT312 Job1 sessionization");
        SessionizationJob.configure(job1, input, sessions, sessionReducers);
        if (!runAndRecord("job1_sessionization", job1)) {
            return finish(fs, run, 1);
        }

        Job job2 = Job.getInstance(conf, "INT312 Job2 daily metrics");
        MetricsAggregationJob.configure(job2, sessions, metrics);
        if (!runAndRecord("job2_metrics", job2)) {
            return finish(fs, run, 1);
        }

        Job job3 = Job.getInstance(conf, "INT312 Job3 basket pairs");
        TransactionPairJob.configure(job3, input, basketPairs, pairReducers);
        if (!runAndRecord("job3_basket_pairs", job3)) {
            return finish(fs, run, 1);
        }

        Job job4 = Job.getInstance(conf, "INT312 Job4 pair frequency");
        PairFrequencyJob.configure(job4, basketPairs, pairCounts, pairReducers);
        if (!runAndRecord("job4_pair_frequency", job4)) {
            return finish(fs, run, 1);
        }
        return finish(fs, run, 0);
    }

    /** Submits one job, waits for it, and records its id, state, timings and all counters. */
    private boolean runAndRecord(String name, Job job) throws IOException, InterruptedException, ClassNotFoundException {
        System.out.println("\n=== Submitting " + name + " ===");
        boolean ok = job.waitForCompletion(true); // true = print progress and counters to the console
        String id = job.getJobID().toString();
        String state = job.getJobState().toString();
        long elapsed = job.getFinishTime() - job.getStartTime();
        summary.add("job\t" + name + "\t" + id + "\t" + state + "\t" + job.getTrackingURL() + "\t" + elapsed);
        for (CounterGroup group : job.getCounters()) {
            for (Counter c : group) {
                summary.add("counter\t" + name + "\t" + group.getName() + "\t" + c.getName() + "\t" + c.getValue());
            }
        }
        System.out.println("=== " + name + " " + id + " finished: " + state + " in " + elapsed + " ms ===");
        return ok;
    }

    private int finish(FileSystem fs, Path run, int exitCode) throws IOException {
        summary.add("run\tstatus\t" + (exitCode == 0 ? "SUCCEEDED" : "FAILED"));
        Path file = new Path(run, "_pipeline/job_summary.tsv");
        try (PrintWriter out = new PrintWriter(new OutputStreamWriter(fs.create(file, false), StandardCharsets.UTF_8))) {
            for (String line : summary) {
                out.println(line);
            }
        }
        System.out.println("\nPipeline " + (exitCode == 0 ? "SUCCEEDED" : "FAILED") + ". Summary: " + fs.makeQualified(file));
        return exitCode;
    }
}
