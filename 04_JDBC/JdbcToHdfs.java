import java.io.*;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.UUID;

public class JdbcToHdfs {
    static final String BASE = "/air_quality/jdbc";
    static final String[][] TABLES = {
        {"aqs_sites", "state_code,county_code,site_number"},
        {"aqs_monitors", "state_code,county_code,site_number,parameter_code,poc"},
        {"daily_aqi_by_county", "state_code,county_code,aqi_date"}
    };
    static int hdfs(String... args) throws Exception {
        String[] cmd = new String[args.length+2];
        cmd[0] = "hdfs"; cmd[1] = "dfs";
        System.arraycopy(args,0,cmd,2,args.length);
        return new ProcessBuilder(cmd).inheritIO().start().waitFor();
    }
    static void require(String... args) throws Exception {
        if (hdfs(args) != 0) throw new IOException("HDFS command failed: "+String.join(" ",args));
    }
    static String csv(String s) {
        return s == null ? "" : "\""+s.replace("\"","\"\"")+"\"";
    }
    static void export(Connection c, String table, String order) throws Exception {
        String target = BASE+"/"+table+".csv";
        if (hdfs("-test","-e",target)==0) {
            System.out.println("EXISTING HDFS FILE - SKIP (not reverified): "+target);
            return;
        }
        long expected;
        try (Statement s=c.createStatement(); ResultSet r=s.executeQuery("SELECT COUNT(*) FROM "+table)) {
            r.next(); expected=r.getLong(1);
        }
        String tmp=BASE+"/."+table+"."+UUID.randomUUID()+".tmp";
        Process p=new ProcessBuilder("hdfs","dfs","-put","-",tmp)
            .redirectError(ProcessBuilder.Redirect.INHERIT)
            .redirectOutput(ProcessBuilder.Redirect.INHERIT).start();
        boolean published=false;
        long count=0;
        try {
            try (PreparedStatement s=c.prepareStatement("SELECT * FROM "+table+" ORDER BY "+order,
                        ResultSet.TYPE_FORWARD_ONLY,ResultSet.CONCUR_READ_ONLY)) {
                s.setFetchSize(1000);
                try (ResultSet r=s.executeQuery(); BufferedWriter w=new BufferedWriter(
                        new OutputStreamWriter(p.getOutputStream(),StandardCharsets.UTF_8), 65536)) {
                    ResultSetMetaData md=r.getMetaData();
                    int n=md.getColumnCount();
                    for(int i=1;i<=n;i++) { if(i>1)w.write(','); w.write(csv(md.getColumnLabel(i))); }
                    w.write('\n');
                    while(r.next()) {
                        for(int i=1;i<=n;i++) { if(i>1)w.write(','); w.write(csv(r.getString(i))); }
                        w.write('\n'); count++;
                        if(count%100000==0) System.out.printf("%s: %,d rows%n",table,count);
                    }
                }
            }
            if(p.waitFor()!=0) throw new IOException("HDFS upload failed: "+table);
            if(count!=expected) throw new IOException("Row count mismatch: "+count+" != "+expected);
            if(hdfs("-test","-e",target)==0) throw new IOException("Target already exists: "+target);
            require("-mv",tmp,target);
            published=true;
            System.out.printf("JDBC EXPORT OK: %s | %,d / %,d rows | %s%n",table,count,expected,target);
        } finally {
            if(p.isAlive()) { p.destroyForcibly(); p.waitFor(); }
            if(!published) hdfs("-rm","-f",tmp);
        }
    }
    public static void main(String[] args) throws Exception {
        String password=System.getenv("AQ_JDBC_PASSWORD");
        if(password==null || password.isEmpty()) throw new IllegalArgumentException("AQ_JDBC_PASSWORD missing");
        Class.forName("com.mysql.cj.jdbc.Driver");
        String url="jdbc:mysql://127.0.0.1:3306/air_quality?useCursorFetch=true&sslMode=DISABLED&allowPublicKeyRetrieval=true&serverTimezone=UTC";
        try(Connection c=DriverManager.getConnection(url,"tv2_jdbc_reader",password)) {
            System.out.println("JDBC CONNECTION OK: "+c.getMetaData().getDatabaseProductVersion());
            require("-mkdir","-p",BASE);
            for(String[] t:TABLES) export(c,t[0],t[1]);
        }
        System.out.println("JDBC RUN COMPLETED");
    }
}
