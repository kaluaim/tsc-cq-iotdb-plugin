package edu.wpi.tsc.cq.plugin.iotdb;

import org.apache.iotdb.udf.api.UDTF;
import org.apache.iotdb.udf.api.access.Row;
import org.apache.iotdb.udf.api.collector.PointCollector;
import org.apache.iotdb.udf.api.customizer.config.UDTFConfigurations;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameterValidator;
import org.apache.iotdb.udf.api.customizer.parameter.UDFParameters;
import org.apache.iotdb.udf.api.customizer.strategy.MappableRowByRowAccessStrategy;
import org.apache.iotdb.udf.api.type.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.zip.GZIPOutputStream;

public class TscCreateIndexUDTF implements UDTF {
    private static final Logger logger = LoggerFactory.getLogger(TscCreateIndexUDTF.class);


    // --- required attrs ---
    private String scope;         // e.g., root.sg1 or root.sg1.d1
    private String hdfsUri;       // e.g., hdfs://localhost:9000 or hdfs://localhost:9000/user/kalnuaim/tsc_index
    private String hdfsPath;      // e.g., /home/kalnuaim/hadoop/bin/hdfs
    private String sparkSubmit;   // e.g., /home/kalnuaim/spark/bin/spark-submit
    private String sparkMaster;   // e.g., local[*] / yarn / spark://host:7077
    private String sparkClass;    // optional --class
    private String tscJar;        // e.g., /opt/tsc/tsc-tools.jar
    private String indexConf;     // e.g., /opt/tsc/index.conf
    private boolean runSpark;     // run spark-submit in terminate()

    // --- optional attrs ---
    private boolean debug;
    private String udfVersion;
    private List<String> providedPaths;

    // --- derived/runtime ---
    private String keyHash;
    private volatile boolean fsInitialized = false;

    private OutputStreamWriter rawOut;
    private long writtenRows = 0;

    // --- global fields ---
    private File localTmpRunDir;
    private File localRawDir;
    private File localMetaFile;


    private String rawOutPath;
    @Override
    public void validate(UDFParameterValidator v) throws Exception {
        v.validateInputSeriesNumber(1, Integer.MAX_VALUE);
    }

    @Override
    public void beforeStart(UDFParameters p, UDTFConfigurations c) throws Exception {
        logger.info("beforestart");
        // ---- read attrs (examples inline) ----
        scope       = mustGet(p, "scope");        // e.g. root.sg1.**
        hdfsUri     = mustGet(p, "hdfs_uri");     // e.g. hdfs://localhost:9000/user/kalnuaim/tsc_index  OR hdfs://localhost:9000
        hdfsPath    = mustGet(p, "hdfs_path");    // e.g., /home/kalnuaim/hadoop/bin/hdfs
        sparkSubmit = mustGet(p, "spark_submit"); // e.g. /home/kalnuaim/spark/bin/spark-submit
        sparkMaster = mustGet(p, "spark_master"); // e.g. local[*]
        tscJar      = mustGet(p, "tsc_jar");      // e.g. /opt/tsc/tsc-tools.jar
        indexConf   = mustGet(p, "index_conf");   // e.g. /opt/tsc/index.conf
        sparkClass  = p.getString("spark_class"); // optional
        runSpark    = Boolean.parseBoolean(p.getString("run_spark"));
        udfVersion  = p.getString("udf_version");
        debug       = Boolean.parseBoolean(p.getString("debug"));
        providedPaths = parsePaths(p.getString("paths")); // optional

        // ---- key: deterministic over scope + (optional) paths + critical attrs ----
        keyHash = sha256(canonicalKey(scope, providedPaths, tscJar, indexConf, udfVersion));

        // IMPORTANT: do NOT touch Hadoop here. IoTDB calls beforeStart() during type inference.
        c.setAccessStrategy(new MappableRowByRowAccessStrategy())
                .setOutputDataType(Type.BOOLEAN); // we emit a dummy Boolean per input row
    }

    @Override
    public void transform(Row row, PointCollector collector) throws Exception {
        this.transform(row);
    }

    @Override
    public Object transform(Row row) throws Exception {
        logger.info("transform");
        // lazy init HDFS + writers on the first actual data row (not in type inference)
        if (!fsInitialized) {
            initHdfsAndWriters(); // may no-op if already built
            fsInitialized = true;
        }

        final long t = row.getTime();
        int i = 0;
        while (true) {
            try {
                if (!row.isNull(i)) {
                    Type tp = row.getDataType(i);
                    String v;
                    switch (tp) {
                        case BOOLEAN: v = Boolean.toString(row.getBoolean(i)); break;
                        case INT32:   v = Integer.toString(row.getInt(i));     break;
                        case INT64:   v = Long.toString(row.getLong(i));       break;
                        case FLOAT:   v = Float.toString(row.getFloat(i));     break;
                        case DOUBLE:  v = Double.toString(row.getDouble(i));   break;
                        case TEXT:    v = escape(row.getString(i));            break;
                        default:      v = "\\N";                               break;
                    }

                    // time \t colIndex \t valueType \t value [\t path]
                    StringBuilder line = new StringBuilder(64);
                    line.append(t).append('\t').append(i).append('\t').append(tp.name()).append('\t').append(v);
                    if (!providedPaths.isEmpty()) {
                        line.append('\t').append(i < providedPaths.size() ? escape(providedPaths.get(i)) : "");
                    }

                    rawOut.write(line.toString());
                    logger.info(line.toString());
                    rawOut.write('\n');
                    writtenRows++;
                    if ((writtenRows % 10000) == 0) rawOut.flush();
                }
                i++;
            } catch (IndexOutOfBoundsException e) {
                break; // no more columns
            }
        }
        return Boolean.TRUE;
    }

    @Override
    public void terminate(PointCollector collector) throws Exception {
        if (rawOut != null) {
            try { rawOut.flush(); } catch (Exception ignore) {}
            try { rawOut.close(); } catch (Exception ignore) {}
        }


        if (runSpark) {
            runSparkJob();
        }


        writeMetadataLocal();
        uploadToHdfs();


        if (debug) {
            collector.putBoolean(System.currentTimeMillis(), false);
        }
    }

    // ----------------- init & IO helpers -----------------

    private void initHdfsAndWriters() throws Exception {
        File base = new File("/tmp", "tsc_" + keyHash);
        localTmpRunDir = new File(base, "raw");
        if (!localTmpRunDir.exists() && !localTmpRunDir.mkdirs()) {
            throw new RuntimeException("Failed to create local tmp dir: " + localTmpRunDir);
        }


        localRawDir = localTmpRunDir;
        File rawOutFile = new File(localRawDir, "part-000.tsv.gz");
        rawOutPath = rawOutFile.getAbsolutePath();


        GZIPOutputStream gz = new GZIPOutputStream(new FileOutputStream(rawOutFile), 1 << 16);
        rawOut = new OutputStreamWriter(gz, StandardCharsets.UTF_8);


        // header
        rawOut.write("# scope=" + scope + "\n");
        rawOut.write("# createdAt=" + Instant.now().toString() + "\n");
        rawOut.write("time\tcolIndex\tvalueType\tvalue");
        if (!providedPaths.isEmpty()) rawOut.write("\tpath");
        rawOut.write("\n");
    }

    private void runSparkJob() throws java.io.IOException, InterruptedException {
        final String inputDir  = hdfsUri + "/tsc_" + keyHash + "/raw";
        final String outputDir = hdfsUri + "/tsc_" + keyHash + "/index";

        List<String> cmd = new ArrayList<>();
        cmd.add(sparkSubmit);
        cmd.add("--master"); cmd.add(sparkMaster);
        cmd.add("--conf");   cmd.add("spark.hadoop.fs.defaultFS=" + hdfsUri);
        if (sparkClass != null && !sparkClass.isEmpty()) {
            cmd.add("--class"); cmd.add(sparkClass);
        }
        cmd.add(tscJar);
        cmd.add("--input");  cmd.add(inputDir);
        cmd.add("--output"); cmd.add(outputDir);
        cmd.add("--conf");   cmd.add(indexConf);

        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.redirectErrorStream(true);

        logger.info("Running Spark Job: " + String.join(" ", cmd));

        Process pr = pb.start();
        try (BufferedReader br = new BufferedReader(new InputStreamReader(pr.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                logger.info("[spark] " + line);
            }
        }

        int code = pr.waitFor();
        if (code != 0) {
            throw new RuntimeException("spark-submit exited with code " + code);
        }
    }


    private Map<String, Object> buildMetaMap() {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("scope", scope);
        meta.put("hdfsUri", hdfsUri);
        meta.put("sparkSubmit", sparkSubmit);
        meta.put("sparkMaster", sparkMaster);
        if (sparkClass != null) meta.put("sparkClass", sparkClass);
        meta.put("tscJar", tscJar);
        meta.put("indexConf", indexConf);
        if (!providedPaths.isEmpty()) meta.put("paths", providedPaths);
        if (udfVersion != null) meta.put("udfVersion", udfVersion);
        meta.put("hash", keyHash);
        meta.put("rows", writtenRows);
        meta.put("createdAt", Instant.now().toString());
        return meta;
    }

    // ----------------- small utils -----------------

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

    private void writeMetadataLocal() throws IOException {
        Map<String, Object> meta = buildMetaMap();
        String json = toJson(meta);
        localMetaFile = new File(localTmpRunDir.getParentFile(), "meta.json");
        try (FileOutputStream out = new FileOutputStream(localMetaFile)) {
            out.write(json.getBytes(StandardCharsets.UTF_8));
        }
    }


    private void uploadToHdfs() throws IOException, InterruptedException {
        logger.info("uploadToHdfs");
        String tmpHdfsPath = hdfsUri + "/_tmp/tsc_" + keyHash;
        String finalHdfsPath = hdfsUri + "/tsc_" + keyHash;

        List<String[]> cmds = new ArrayList<>();
        cmds.add(new String[]{hdfsPath, "dfs", "-mkdir", "-p", tmpHdfsPath + "/raw"});
        cmds.add(new String[]{hdfsPath, "dfs", "-put", "-f", rawOutPath, tmpHdfsPath + "/raw/part-000.tsv.gz"});
        cmds.add(new String[]{hdfsPath, "dfs", "-put", "-f", localMetaFile.getAbsolutePath(), tmpHdfsPath + "/meta.json"});
        cmds.add(new String[]{hdfsPath, "dfs", "-mkdir", "-p", hdfsUri});
        cmds.add(new String[]{hdfsPath, "dfs", "-mv", tmpHdfsPath, finalHdfsPath});

        for (String[] cmd : cmds) {
            logger.info("[hdfs] Running: " + String.join(" ", cmd));
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.redirectErrorStream(true);
            Process pr = pb.start();

            try (BufferedReader br = new BufferedReader(new InputStreamReader(pr.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    logger.info("[hdfs] " + line);
                }
            }

            int exit = pr.waitFor();
            if (exit != 0) {
                System.err.println("[hdfs] Command failed with exit code " + exit + ": " + String.join(" ", cmd));
                throw new IOException("Command failed: " + String.join(" ", cmd));
            }
        }
    }

}
