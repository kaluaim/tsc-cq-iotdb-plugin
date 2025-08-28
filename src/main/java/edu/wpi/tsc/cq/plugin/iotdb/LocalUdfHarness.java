package edu.wpi.tsc.cq.plugin.iotdb;

import org.apache.iotdb.udf.api.UDTF;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.type.Binary;
import org.apache.iotdb.udf.api.type.Type;

import java.io.IOException;
import java.time.ZoneId;
import java.util.*;

public class LocalUdfHarness {

    public static void main(String[] args) throws Exception {
        // ---- choose which UDTF to test ----
//        UDTF udtf = new TscCreateIndexUDTF();   // use for index builder
        UDTF udtf = new TscCQueryUDTF();          // use for cquery

        // ---- fake UDF parameters (mimic IoTDB) ----
        Map<String, String> attrs = new HashMap<>();
        attrs.put("tsc_jar",   "opt/tsc/tsc-tools.jar");
        attrs.put("dataset",  "vehicle_ds");
        attrs.put("index_conf", "/opt/tsc/conf/index.conf");
        attrs.put("query_conf", "/opt/tsc/conf/query.conf");
        // for index UDTF, use "indexConf" instead of "queryConf"
        attrs.put("scope", "root.sg1.**");
        attrs.put("hdfs_uri", "hdfs://localhost:9000/user/kalnuaim");
        attrs.put("hdfs_path", "/home/kalnuaim/hadoop/bin/hdfs");
        attrs.put("spark_submit", "/home/kalnuaim/spark/bin/spark-submit");
        attrs.put("spark_master", "local[*]");


        // ---- fake input schema: one DOUBLE column (s1) ----
        Type[] inputTypes = new Type[] { Type.DOUBLE };

        // ---- create stubs ----
        FakeParameters p = new FakeParameters(attrs, inputTypes);
        FakeConfigurations cfg = new FakeConfigurations(ZoneId.systemDefault());
        FakeCollector out = new FakeCollector();

        // ---- call beforeStart (this will trigger your Spark process) ----
        udtf.beforeStart(p, cfg);

        // ---- OPTIONAL: feed a couple of fake rows to get an ack emission ----
        // (Only needed if your transform() puts an ack on first row.)
        Row r1 = new FakeRow(1000L, new Object[]{ 10.5 });
        Row r2 = new FakeRow(2000L, new Object[]{ 20.0 });
        try {
            System.out.println("UDTF  transform");
            udtf.transform(r1, out);
            udtf.transform(r2, out);
        } catch (UnsupportedOperationException ignore) {
            // if your UDTF doesn't implement row-based transform, that's fine
            System.out.println("UDTF doesn't implement row-based transform");
        }

        // ---- done ----
        udtf.terminate(null);
        System.out.println("Local harness finished. Output rows captured above.");
    }

    /* ===================== STUBS (minimal) ===================== */

    // Minimal UDFParameters: attrs + per-column data types
    static class FakeParameters extends UDFParameters {
        private final Map<String, String> attrs;
        private final Type[] inputTypes;

        FakeParameters(Map<String, String> attrs, Type[] inputTypes) {
            super(null, null, null);
            this.attrs = attrs;
            this.inputTypes = inputTypes;
        }

        @Override public boolean hasAttribute(String key) { return attrs.containsKey(key); }
        @Override public String getString(String key) { return attrs.get(key); }

        // we only need column 0 for most uses; expand if you pass multiple series
        @Override public Type getDataType(int columnIndex) { return inputTypes[columnIndex]; }

        // --- the remaining UDFParameters methods may not be needed by your code.
        // implement minimal versions or throw if accidentally called:
        public int getPathsSize() { return inputTypes.length; }
        public String getPath(int i) { return "root.sg1.d1.s" + (i+1); }

        // If your IDE asks for more default methods (depending on UDF API minor),
        // add no-op or UnsupportedOperationException implementations as needed.
    }

    // Minimal UDTFConfigurations: capture what your UDTF sets (type/strategy)
    static class FakeConfigurations extends UDTFConfigurations {
        Type outType;

        public FakeConfigurations(ZoneId zoneId) {
            super(zoneId);
        }

        @Override public UDTFConfigurations setOutputDataType(Type dataType) { this.outType = dataType;
            return null;
        }

        // we don't simulate access strategy behavior here; just accept the call
        public void setAccessStrategy(Object strategy) { /* accept */ }

        // If your UDF API has more methods, add empty implementations here.
    }

    // Minimal Row with a single timestamp + N columns
    static class FakeRow implements Row {
        private final long time;
        private final Object[] values;

        FakeRow(long time, Object[] values) { this.time = time; this.values = values; }

        @Override public long getTime() { return time; }
        @Override public boolean isNull(int index) { return values[index] == null; }

        @Override
        public int size() {
            return 0;
        }

        @Override public Type getDataType(int index) {
            Object v = values[index];
            if (v instanceof Integer) return Type.INT32;
            if (v instanceof Long)    return Type.INT64;
            if (v instanceof Float)   return Type.FLOAT;
            if (v instanceof Double)  return Type.DOUBLE;
            throw new IllegalArgumentException("Unsupported value type: " + v);
        }
        @Override public int getInt(int index)    { return ((Number)values[index]).intValue(); }
        @Override public long getLong(int index)  { return ((Number)values[index]).longValue(); }
        @Override public float getFloat(int index){ return ((Number)values[index]).floatValue(); }
        @Override public double getDouble(int index){ return ((Number)values[index]).doubleValue(); }

        @Override
        public boolean getBoolean(int i) throws IOException {
            return false;
        }

        @Override
        public Binary getBinary(int i) throws IOException {
            return null;
        }

        @Override
        public String getString(int i) throws IOException {
            return null;
        }

        // add getters for TEXT/BOOLEAN if you need them later.
    }

    // Collect emitted points and print them
    static class FakeCollector implements PointCollector {
        @Override public void putBoolean(long t, boolean v) {
            System.out.printf("OUT: t=%d, boolean=%s%n", t, v);
        }

        @Override
        public void putBinary(long l, Binary binary) throws IOException {

        }

        @Override
        public void putString(long l, String s) throws IOException {

        }

        @Override public void putInt(long t, int v) {
            System.out.printf("OUT: t=%d, int=%d%n", t, v);
        }
        @Override public void putLong(long t, long v) {
            System.out.printf("OUT: t=%d, long=%d%n", t, v);
        }
        @Override public void putFloat(long t, float v) {
            System.out.printf("OUT: t=%d, float=%f%n", t, v);
        }
        @Override public void putDouble(long t, double v) {
            System.out.printf("OUT: t=%d, double=%f%n", t, v);
        }
        // add TEXT methods if needed
    }
}

