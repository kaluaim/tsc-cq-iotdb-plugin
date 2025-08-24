package edu.wpi.tsc.cq.plugin.iotdb;

import org.apache.iotdb.udf.api.UDTF;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameterValidator;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.customizer.strategy.RowByRowAccessStrategy;
import org.apache.iotdb.udf.api.type.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class TscCreateIndexUDTF implements UDTF {
    private static final Logger logger = LoggerFactory.getLogger(TscCreateIndexUDTF.class);
    private static final AtomicInteger activeInstances = new AtomicInteger();
    private static final AtomicLong totalWrittenRows = new AtomicLong(0);

    private String scope, hdfsUri, hdfsPath, sparkSubmit, sparkMaster, tscJar, indexConf, udfVersion;
    private boolean debug;
    private List<String> providedPaths;

    private String keyHash;
    private OutputStreamWriter rawOut;
    private long writtenRows = 0;

    private File localTmpRunDir, localRawDir, localMetaFile;
    private String rawOutPath;

    @Override
    public void validate(UDFParameterValidator v) throws Exception {
        v.validateInputSeriesNumber(1, Integer.MAX_VALUE);
    }

    @Override
    public void beforeStart(UDFParameters p, UDTFConfigurations c) throws Exception {
        logger.info("beforeStart");

        scope = mustGet(p, "scope");
        hdfsUri = mustGet(p, "hdfs_uri");
        hdfsPath = mustGet(p, "hdfs_path");
        sparkSubmit = mustGet(p, "spark_submit");
        sparkMaster = mustGet(p, "spark_master");
        tscJar = mustGet(p, "tsc_jar");
        indexConf = mustGet(p, "index_conf");
        udfVersion = p.getString("udf_version");
        debug = Boolean.parseBoolean(p.getString("debug"));
        providedPaths = parsePaths(p.getString("paths"));

        keyHash = sha256(canonicalKey(scope, providedPaths, tscJar, indexConf, udfVersion));

        initHdfsAndWriters();

        logger.info("UDF Parameters: scope={}, hdfs_uri={}, hdfs_path={}, spark_submit={}, spark_master={}, tsc_jar={}, index_conf={}, debug={}",
                scope, hdfsUri, hdfsPath, sparkSubmit, sparkMaster, tscJar, indexConf, debug);

        c.setAccessStrategy(new RowByRowAccessStrategy()).setOutputDataType(Type.BOOLEAN);
    }

    private boolean didWrite = false;
    @Override
    public void transform(Row row, PointCollector collector) throws Exception {
        logger.info("transform(Row row, PointCollector collector)");

        if (!didWrite) {
            activeInstances.incrementAndGet();
            didWrite = true;
        }

        final long t = row.getTime();
        int i = 0;
        if (!row.isNull(i)) {
            Type tp = row.getDataType(i);
            String v;
            switch (tp) {
                case BOOLEAN: v = Boolean.toString(row.getBoolean(i)); break;
                case INT32:   v = Integer.toString(row.getInt(i)); break;
                case INT64:   v = Long.toString(row.getLong(i)); break;
                case FLOAT:   v = Float.toString(row.getFloat(i)); break;
                case DOUBLE:  v = Double.toString(row.getDouble(i)); break;
                case TEXT:    v = escape(row.getString(i)); break;
                default:      v = "\\N"; break;
            }

            StringBuilder line = new StringBuilder(64);
            line.append(t).append('\t').append(v);
            rawOut.write(line.toString());
            rawOut.write('\n');
            logger.info("Row line: {}", line);
            writtenRows++;
            totalWrittenRows.incrementAndGet();
            if ((writtenRows % 10000) == 0) rawOut.flush();
        }
        collector.putBoolean(row.getTime(), true);
    }

    @Override
    public void terminate(PointCollector collector) throws Exception {
        logger.info("terminate(): local rows = {}, global rows = {}", writtenRows, totalWrittenRows.get());

        long start = System.currentTimeMillis();

        if (rawOut != null) {
            try { rawOut.flush(); } catch (Exception ignore) {}
            try { rawOut.close(); } catch (Exception ignore) {}
        }

        writeMetadataLocal();
        uploadToHdfs();

        synchronized (TscCreateIndexUDTF.class) {
            logger.info("All rows now: {}, Active instants: {}", totalWrittenRows.get(), activeInstances.get());
            if (totalWrittenRows.get() > 0 && activeInstances.decrementAndGet() == 0) {
                logger.info("All sensors done. Running write/upload/spark...");
                runSparkJob();
            } else {
                logger.info("Skip spark, still waiting.");
            }
        }

        long end = System.currentTimeMillis();
        logger.info("terminate() finished in {} ms", (end - start));
    }

    private void initHdfsAndWriters() throws Exception {
        logger.info("initHdfsAndWriters");
        File base = new File("/tmp", "tsc_" + keyHash);
        localTmpRunDir = new File(base, "raw");
        if (!localTmpRunDir.exists() && !localTmpRunDir.mkdirs()) {
            throw new RuntimeException("Failed to create local tmp dir: " + localTmpRunDir);
        }

        localRawDir = localTmpRunDir;
        File rawOutFile = new File(localRawDir, "part-000.tsv");
        rawOutPath = rawOutFile.getAbsolutePath();

        rawOut = new OutputStreamWriter(new FileOutputStream(rawOutFile), StandardCharsets.UTF_8);

//        rawOut.write("# scope=" + scope + "\n");
//        rawOut.write("# createdAt=" + Instant.now().toString() + "\n");
        rawOut.write("time\tvalue");
        if (!providedPaths.isEmpty()) rawOut.write("\tpath");
        rawOut.write("\n");

        logger.info("Done: initHdfsAndWriters");
    }

    private void runSparkJob() throws IOException, InterruptedException {
        final String inputDir = hdfsUri + "/tsc_" + keyHash + "/raw";
        final String outputDir = hdfsUri + "/tsc_" + keyHash + "/index";

        List<String> cmd = new ArrayList<>();
        cmd.add(sparkSubmit);
        cmd.add("--master"); cmd.add(sparkMaster);
        cmd.add("--class"); cmd.add("org.apache.spark.edu.wpi.dsrg.convergence.converge");
        cmd.add(tscJar);cmd.add("-iotdbIndex");
        cmd.add("--input"); cmd.add(inputDir);
        cmd.add("--output"); cmd.add(outputDir);
        cmd.add("--conf"); cmd.add(indexConf);

        logger.info("Running Spark Job: {}", String.join(" ", cmd));

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectErrorStream(true);
        Process pr = pb.start();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(pr.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                logger.info("[spark] {}", line);
            }
        }

        int code = pr.waitFor();
        if (code != 0) {
            throw new RuntimeException("spark-submit exited with code " + code);
        }
        logger.info("Spark job completed with exit code {}", code);
    }

    private void uploadToHdfs() throws IOException, InterruptedException {
        logger.info("uploadToHdfs()");
        String hdfsFilePath = hdfsUri + "/tsc_" + keyHash;

        List<String[]> cmds = Arrays.asList(
                new String[]{hdfsPath, "dfs", "-mkdir", "-p", hdfsFilePath + "/raw"},
                new String[]{hdfsPath, "dfs", "-put", rawOutPath, hdfsFilePath + "/raw/part-" + System.nanoTime() + ".tsv"},
                new String[]{hdfsPath, "dfs", "-put", "-f", localMetaFile.getAbsolutePath(), hdfsFilePath + "/meta.json"},
                new String[]{hdfsPath, "dfs", "-mkdir", "-p", hdfsUri}
        );

        for (String[] cmd : cmds) {
            logger.info("[hdfs] Running: {}", String.join(" ", cmd));
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectErrorStream(true);
            Process pr = pb.start();

            try (BufferedReader br = new BufferedReader(new InputStreamReader(pr.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    logger.info("[hdfs] {}", line);
                }
            }

            int exit = pr.waitFor();
            if (exit != 0) {
                logger.error("[hdfs] Command failed with exit code {}: {}", exit, String.join(" ", cmd));
                throw new IOException("Command failed: " + String.join(" ", cmd));
            }
        }
    }

    private void writeMetadataLocal() throws IOException {
        File base = new File("/tmp", "tsc_" + keyHash);
        localTmpRunDir = new File(base, "raw");

        if (localTmpRunDir == null) {
            throw new IllegalStateException("localTmpRunDir is null");
        }

        Map<String, Object> meta = buildMetaMap();
        if (meta == null) {
            throw new IllegalStateException("buildMetaMap() returned null");
        }

        String json = toJson(meta);  // make sure this method handles nulls inside meta

        localMetaFile = new File(localTmpRunDir.getParentFile(), "meta.json");

        logger.info("Writing metadata to {}", localMetaFile.getAbsolutePath());
        logger.info("Total rows written: {}", writtenRows);

        try (FileOutputStream out = new FileOutputStream(localMetaFile)) {
            out.write(json.getBytes(StandardCharsets.UTF_8));
        }
    }


    private static String mustGet(UDFParameters p, String key) {
        String v = p.getString(key);
        if (v == null || v.isEmpty()) {
            throw new IllegalArgumentException("Missing required attribute: '" + key + "'");
        }
        return v;
    }

    private static List<String> parsePaths(String raw) {
        List<String> list = new ArrayList<>();
        if (raw == null) return list;
        for (String tok : raw.split("[,\\n\\r\\t ]+")) {
            String s = tok.trim();
            if (!s.isEmpty()) list.add(s);
        }
        return list;
    }

    private static String canonicalKey(String scope, List<String> paths, String tscJar, String indexConf, String udfVersion) throws Exception {
        StringBuilder sb = new StringBuilder();
        sb.append("scope=").append(scope).append('\n');
        if (udfVersion != null) sb.append("udf=").append(udfVersion).append('\n');
        sb.append("tscJar=").append(tscJar).append('\n');
        sb.append("indexConf=").append(indexConf).append('\n');
        if (paths != null && !paths.isEmpty()) {
            List<String> cp = new ArrayList<>(paths);
            Collections.sort(cp);
            for (String pth : cp) sb.append("path=").append(pth).append('\n');
        }
        return sb.toString();
    }

    private static String sha256(String s) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] dig = md.digest(s.getBytes(StandardCharsets.UTF_8));
        StringBuilder sb = new StringBuilder();
        for (byte b : dig) sb.append(String.format("%02x", b));
        return sb.toString();
    }

    private static String escape(String s) {
        if (s == null) return "";
        boolean needs = s.indexOf('\t') >= 0 || s.indexOf('\n') >= 0 || s.indexOf('\r') >= 0;
        if (!needs) return s;
        return s.replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r");
    }

    private static String toJson(Map<String, Object> m) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, Object> e : m.entrySet()) {
            if (!first) sb.append(',');
            first = false;
            sb.append('"').append(e.getKey().replace("\"","\\\"")).append('"').append(':');
            Object v = e.getValue();
            if (v instanceof Number || v instanceof Boolean) {
                sb.append(v.toString());
            } else if (v instanceof List) {
                sb.append('[');
                boolean f2 = true;
                for (Object o : (List<?>) v) {
                    if (!f2) sb.append(',');
                    f2 = false;
                    sb.append('"').append(String.valueOf(o).replace("\"","\\\"")).append('"');
                }
                sb.append(']');
            } else {
                sb.append('"').append(String.valueOf(v).replace("\"","\\\"")).append('"');
            }
        }
        sb.append('}');
        return sb.toString();
    }

    private Map<String, Object> buildMetaMap() {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("scope", scope);
        meta.put("hdfsUri", hdfsUri);
        meta.put("sparkSubmit", sparkSubmit);
        meta.put("sparkMaster", sparkMaster);
        meta.put("tscJar", tscJar);
        meta.put("indexConf", indexConf);
        if (!providedPaths.isEmpty()) meta.put("paths", providedPaths);
        if (udfVersion != null) meta.put("udfVersion", udfVersion);
        meta.put("hash", keyHash);
        meta.put("rows", totalWrittenRows.get());
        meta.put("createdAt", Instant.now().toString());
        return meta;
    }
}
