package com.rssaustin.push.management.dao;

import com.rssaustin.push.management.entity.*;
import com.rssaustin.push.management.dto.ManagementInput.*;
import com.rssaustin.push.management.dto.ManagementOutput.*;
import com.rssaustin.push.management.service.ManagementError;
import org.springframework.jdbc.core.*;
import org.springframework.jdbc.support.*;
import org.springframework.stereotype.Repository;
import java.sql.*;
import java.util.*;

@Repository
public class ManagementStore {
    private final JdbcTemplate db;
    public ManagementStore(JdbcTemplate db){this.db=db;}
    private static final RowMapper<Account> ACCOUNT=(r,i)->new Account(r.getLong("id"),r.getString("name"),r.getString("channel"),r.getString("config_ref"));
    private static final RowMapper<Template> TEMPLATE=(r,i)->new Template(r.getLong("id"),r.getString("name"),r.getString("owner"),r.getString("receiver_type"),r.getString("category"),r.getString("shield"),r.getString("mode_name"),r.getString("channel"),r.getLong("account_id"),r.getString("subject"),r.getString("body"),r.getString("status"),r.getObject("xxl_job_id",Integer.class));
    private long insert(String sql,Object... args){
        KeyHolder key=new GeneratedKeyHolder();
        db.update(conn->{var p=conn.prepareStatement(sql, new String[]{"id"});for(int i=0;i<args.length;i++)p.setObject(i+1,args[i]);return p;},key);
        return Objects.requireNonNull(key.getKey()).longValue();
    }
    private <T>T one(String sql,RowMapper<T> mapper,long id){
        return db.query(sql,mapper,id).stream().findFirst().orElseThrow(ManagementError::missing);
    }
    private static String like(String q){return "%"+q.toLowerCase(Locale.ROOT).replace("!","!!").replace("%","!%").replace("_","!_")+"%";}
    public List<Account> accounts(String q){return db.query("select * from mg_account where lower(name) like ? escape '!' order by id desc",ACCOUNT,like(q));}
    public Account account(long id){return one("select * from mg_account where id=?",ACCOUNT,id);}
    public long add(AccountForm f){return insert("insert into mg_account(name,channel,config_ref) values(?,?,?)",f.name(),f.channel(),f.configRef());}
    public void edit(long id,AccountForm f){db.update("update mg_account set name=?,channel=?,config_ref=? where id=?",f.name(),f.channel(),f.configRef(),id);}
    public boolean accountUsed(long id){return db.queryForObject("select count(*) from mg_template where account_id=?",Integer.class,id)>0;}
    public void deleteAccount(long id){if(db.update("delete from mg_account where id=?",id)==0)throw ManagementError.missing();}
    public List<Template> templates(String q){return db.query("select * from mg_template where lower(name) like ? escape '!' or lower(owner) like ? escape '!' order by id desc",TEMPLATE,like(q),like(q));}
    public Template template(long id){return one("select * from mg_template where id=?",TEMPLATE,id);}
    public Template lock(long id){return one("select * from mg_template where id=? for update",TEMPLATE,id);}
    public long add(TemplateForm t){return insert("insert into mg_template(name,owner,receiver_type,category,shield,mode_name,channel,account_id,subject,body,status) values(?,?,?,?,?,?,?,?,?,?,'ACTIVE')",t.name(),t.owner(),t.receiverType(),t.category(),t.shield(),t.mode(),t.channel(),t.accountId(),t.subject(),t.body());}
    public void edit(long id,TemplateForm t){db.update("update mg_template set name=?,owner=?,receiver_type=?,category=?,shield=?,mode_name=?,channel=?,account_id=?,subject=?,body=? where id=?",t.name(),t.owner(),t.receiverType(),t.category(),t.shield(),t.mode(),t.channel(),t.accountId(),t.subject(),t.body(),id);}
    public void job(long id,Integer job){db.update("update mg_template set xxl_job_id=? where id=?",job,id);}
    public void recall(long id){db.update("update mg_template set status='RECALLED' where id=?",id);cancelDeferred(id);}
    public void cancelDeferred(long id){db.update("update mg_delivery set stage='CANCELLED',payload=null,due_ms=null where template_id=? and stage in ('DEFERRED','READY','REJECTED')",id);}
    public void delete(long id){cancelDeferred(id);db.update("delete from mg_template where id=?",id);}
    public Audience audience(long id){var name=db.queryForObject("select audience_name from mg_template where id=?",String.class,id);return new Audience(db.queryForObject("select count(*) from mg_audience where template_id=?",Integer.class,id),name);}
    public void clearAudience(long id,String filename){db.update("delete from mg_audience where template_id=?",id);db.update("update mg_template set audience_name=? where id=?",filename,id);}
    public void addRow(long id,int row,String receiver,String json){db.update("insert into mg_audience(template_id,row_no,receiver,variables) values(?,?,?,?)",id,row,receiver,json);}
    public record Row(String receiver,String json) {}
    public List<Row> rows(long id){return db.query("select receiver,variables from mg_audience where template_id=? order by row_no",(r,i)->new Row(r.getString(1),r.getString(2)),id);}
    public void delivery(String message,long template,String channel,String receiver,String stage,long now,Long due,String payload){
        db.update("insert into mg_delivery(message_id,template_id,channel,receiver,stage,at_ms,due_ms,payload) values(?,?,?,?,?,?,?,?)",message,template,channel,receiver,stage,now,due,payload);}
    @org.springframework.transaction.annotation.Transactional public void outcome(String id,String state){
        db.update("update mg_delivery set stage=?,due_ms=null,payload=case when ?='REJECTED' and exists (select 1 from mg_dispatch_member where message_id=?) then payload else null end where message_id=? and stage='SUBMITTING'",state,state,id,id);
        db.update("delete from mg_submit_claim where message_id=?",id);
    }
    public record Pending(String id,long template,String receiver,String channel,String payload) {}
    public List<Pending> due(long now){return db.query("select message_id,template_id,receiver,channel,payload from mg_delivery where stage='DEFERRED' and due_ms<=? order by due_ms,message_id limit 100",(r,i)->new Pending(r.getString(1),r.getLong(2),r.getString(3),r.getString(4),r.getString(5)),now);}
    public boolean claim(String msg){return db.update("update mg_delivery set stage='SUBMITTING' where message_id=? and stage='DEFERRED'",msg)==1;}
}
