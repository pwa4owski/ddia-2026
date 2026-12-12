import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;

import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class EventTotals extends Configured implements Tool {
    public enum Events {
        MALFORMED_ROWS
    }

    public static class Totals implements Writable {
        private long count;
        private long cents;

        void set(long count, long cents) {
            this.count = count;
            this.cents = cents;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(count);
            out.writeLong(cents);
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            count = in.readLong();
            cents = in.readLong();
        }

        @Override
        public String toString() {
            return count + "\t" + BigDecimal.valueOf(cents, 2).toPlainString();
        }
    }

    public static class EventMapper extends Mapper<LongWritable, Text, Text, Totals> {
        private final Text type = new Text();
        private final Totals totals = new Totals();

        @Override
        protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            EventRow event;
            try {
                event = EventRow.parse(line.toString());
            } catch (IllegalArgumentException e) {
                context.getCounter(Events.MALFORMED_ROWS).increment(1);
                return;
            }
            type.set(event.type());
            totals.set(1, event.cents());
            context.write(type, totals);
        }
    }

    public static class TotalsReducer extends Reducer<Text, Totals, Text, Totals> {
        private final Totals result = new Totals();

        @Override
        protected void reduce(Text type, Iterable<Totals> values, Context context)
                throws IOException, InterruptedException {
            long count = 0;
            long cents = 0;
            for (Totals value : values) {
                count = Math.addExact(count, value.count);
                cents = Math.addExact(cents, value.cents);
            }
            result.set(count, cents);
            context.write(type, result);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3 || (!args[2].equals("on") && !args[2].equals("off"))) {
            System.err.println("Usage: EventTotals <input> <output> <on|off>");
            return 2;
        }

        Job job = Job.getInstance(getConf(), "Event totals (combiner " + args[2] + ")");
        job.setJarByClass(EventTotals.class);
        job.setMapperClass(EventMapper.class);
        job.setReducerClass(TotalsReducer.class);
        if (args[2].equals("on")) {
            job.setCombinerClass(TotalsReducer.class);
        }
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Totals.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new EventTotals(), args));
    }
}
