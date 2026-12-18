package com.rssaustin.push.management.dao;

import com.rssaustin.push.management.service.ManagementError;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.util.List;

/** Logical operation identity is (template, run, row). Message IDs never change on recovery. */
@Repository
public class RunLedger {
    private final JdbcTemplate sql;
    public RunLedger(JdbcTemplate sql) { this.sql = sql; }
    public record Run(long templateId,String runKey,long createdMs,int rows) {}
    public record Row(int rowNo,String messageId,String state,int attempts) {}
    public record Packet(String id,String channel,String payload) {}
    public record Binding(long templateId,Integer jobId) {}
    public long now() {
        return sql.queryForObject("select UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))",(r,i)->r.getBigDecimal(1).movePointRight(3).longValue());
    }
    public boolean exists(long template,String key) {
        return sql.queryForObject("select count(*) from mg_dispatch_run where template_id=? and run_key=?",Integer.class,template,key)>0;
    }
    public void add(long template,String key,int size) {
        sql.update("insert into mg_dispatch_run(template_id,run_key,created_ms,row_count) values(?,?,?,?)",template,key,now(),size);
    }
    public void member(long template,String key,int row,String message) {
        sql.update("insert into mg_dispatch_member(template_id,run_key,row_no,message_id) values(?,?,?,?)",template,key,row,message);
    }
    public List<Run> runs(long template,int limit) {
        return sql.query("select template_id,run_key,created_ms,row_count from mg_dispatch_run where template_id=? order by created_ms desc,run_key limit ?",
            (r,i)->new Run(r.getLong(1),r.getString(2),r.getLong(3),r.getInt(4)),template,limit);
    }
    public List<Row> rows(long template,String key) {
        if(!exists(template,key))throw ManagementError.missing();
        // AudienceCsv caps every immutable run at 1,000 recipients.
        return sql.query("select m.row_no,m.message_id,d.stage,m.attempts from mg_dispatch_member m join mg_delivery d on d.message_id=m.message_id where m.template_id=? and m.run_key=? order by m.row_no",
            (r,i)->new Row(r.getInt(1),r.getString(2),r.getString(3),r.getInt(4)),template,key);
    }
    public Packet acquire(long template,String key,int row,String expected) {
        var records=sql.query("select d.message_id,d.channel,d.payload from mg_dispatch_member m join mg_delivery d on d.message_id=m.message_id where m.template_id=? and m.run_key=? and m.row_no=?",
                (r,i)->new Packet(r.getString(1),r.getString(2),r.getString(3)),template,key,row);
        if(records.isEmpty())throw ManagementError.missing();
        var p=records.get(0);
        if(sql.update("update mg_delivery set stage='SUBMITTING' where message_id=? and stage=?",p.id,expected)!=1)return null;
        if(p.payload==null)throw new IllegalStateException("待处理明细缺少快照");
        stamp(p.id);
        return p;
    }
    public void stamp(String id) {
        sql.update("insert into mg_submit_claim(message_id,claimed_ms) values(?,?)",id,now());
        sql.update("update mg_dispatch_member set attempts=attempts+1 where message_id=?",id);
    }
    public int stale() {
        long cutoff=now()-300_000;
        var ids=sql.queryForList("select message_id from mg_submit_claim where claimed_ms<? order by claimed_ms,message_id limit 100",String.class,cutoff);
        int count=0;
        for(String id:ids) {
            int changed=sql.update("update mg_delivery set stage='UNKNOWN',payload=null,due_ms=null where message_id=? and stage='SUBMITTING' and exists (select 1 from mg_submit_claim where message_id=? and claimed_ms<?)",id,id,cutoff);
            if(changed==1){sql.update("delete from mg_submit_claim where message_id=?",id);count++;}
        }
        return count;
    }
    public List<Binding> bindings() {
        return sql.query("select id,xxl_job_id from mg_template where mode_name='SCHEDULED' or xxl_job_id is not null order by id",
           (r,i)->new Binding(r.getLong(1),r.getObject(2,Integer.class)));
    }
}
