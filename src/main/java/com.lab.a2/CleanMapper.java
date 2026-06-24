package com.lab.a2;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

import java.io.IOException;
import java.text.SimpleDateFormat;

public class CleanMapper extends Mapper<LongWritable, Text, Text, Text> {

    private MultipleOutputs<Text, Text> mos;

    private static final int COL_STATION = 0;
    private static final int COL_DATE    = 1;
    private static final int COL_PRECTOT = 5;
    private static final int COL_T2M     = 8;
    private static final int COL_WS10M   = 16;

    private static final SimpleDateFormat DATE_FORMAT = new SimpleDateFormat("yyyy-MM-dd");

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        mos = new MultipleOutputs<>(context);
        DATE_FORMAT.setLenient(false);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString();
        if (line.startsWith("station")) return;

        String[] fields = line.split(",");
        String reason = null;

        if (fields.length != 22) {
            reason = "COLUMN_COUNT_MISMATCH:" + fields.length;
        }
        else if (!fields[COL_STATION].matches("[A-Za-z0-9_]+")) {
            reason = "INVALID_STATION";
        }
        else if (!isValidDate(fields[COL_DATE])) {
            reason = "INVALID_DATE";
        }
        else if (!areMetricsNumeric(fields)) {
            reason = "NON_NUMERIC_VALUE";
        }
        else if (Double.parseDouble(fields[COL_PRECTOT]) < 0) {
            reason = "PRECTOT_NEGATIVE";
        }
        else if (Math.abs(Double.parseDouble(fields[COL_T2M])) > 50) {
            reason = "T2M_OUTLIER";
        }
        else if (Double.parseDouble(fields[COL_WS10M]) < 0 ||
                Double.parseDouble(fields[COL_WS10M]) > 100) {
            reason = "WS10M_OUTLIER";
        }

        if (reason != null) {
            mos.write("rejected", new Text(line), new Text(reason));
        } else {
            mos.write("cleaned", new Text(line), new Text("OK"));
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        mos.close();
    }

    private boolean isValidDate(String dateStr) {
        try {
            DATE_FORMAT.parse(dateStr);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private boolean areMetricsNumeric(String[] fields) {
        for (int i = 4; i < fields.length; i++) {
            try {
                Double.parseDouble(fields[i]);
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }
}
