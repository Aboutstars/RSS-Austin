package com.rssaustin.push.rssdelivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.feishu.FeishuMessage;
import com.rssaustin.push.ingest.config.FeedSettings;
import com.rssaustin.push.management.service.ManagementError;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.*;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import java.sql.*;
import java.time.*;
import java.util.*;
import static com.rssaustin.push.management.service.ManagementError.*;

@Repository
public class RssDeliveryStore {
    private final JdbcTemplate db; private final FeedSettings settings; private final ObjectMapper mapper;
    private static final RowMapper<RssSubscription> SUB=(r,i)->new RssSubscription(r.getLong("id"),r.getString("name"),r.getString("source_id"),
        r.getString("keyword_text"),r.getString("mode_name"),r.getString("channel"),r.getString("receiver"),r.getBoolean("quiet"),r.getBoolean("enabled"));
    private static final RowMapper<RssDelivery> ROW=(r,i)->new RssDelivery(r.getString("message_id"),r.getLong("subscription_id"),r.getString("channel"),
        r.getString("receiver"),r.getString("mode_name"),r.getString("state"),r.getLong("due_ms"),r.getLong("created_ms"),r.getInt("attempts"),r.getInt("item_count"));
    public RssDeliveryStore(JdbcTemplate db,FeedSettings settings,ObjectMapper mapper){this.db=db;this.settings=settings;this.mapper=mapper;}
    long now(){return db.queryForObject("select UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))",(r,i)->r.getBigDecimal(1).movePointRight(3).longValue());}
    private String text(String s,String key,int max,boolean required){
        if(s==null || s.strip().length()>max || (required&&s.isBlank())||s.chars().anyMatch(Character::isISOControl))throw invalid(key,"字段为空、过长或含控制字符");
        return s.strip();
    }
    private SubscriptionForm valid(SubscriptionForm f){
        if(f==null)throw invalid("document","需要订阅配置");
        String name=text(f.name(),"name",96,true),src=text(f.sourceId(),"sourceId",48,true),key=text(f.keyword(),"keyword",128,false);
        if(settings.sources().stream().noneMatch(s->s.id().equals(src)))throw invalid("sourceId","请选择已配置的源");
        if(!Set.of("REALTIME","DAILY").contains(f.mode()==null?"":f.mode()))throw invalid("mode","模式无效");
        if(!Set.of("EMAIL","FEISHU").contains(f.channel()==null?"":f.channel()))throw invalid("channel","渠道无效");
        if(f.quiet()==null||f.enabled()==null)throw invalid("enabled","必须明确启停和免打扰状态");
        String to=text(f.receiver(),"receiver",254,true);
        if("EMAIL".equals(f.channel()))try{
            int at=to.lastIndexOf('@');if(at>=0)to=to.substring(0,at+1)+to.substring(at+1).toLowerCase(Locale.ROOT);
            new PushMessage(1,"validation",1,to,ChannelType.EMAIL,MessageType.REALTIME,"x","x",1);
        }catch(IllegalArgumentException e){throw invalid("receiver","需要单个有效邮箱");}
        else if(!FeishuMessage.validAlias(to))throw invalid("receiver","需要已批准群别名，不能填写 URL");
        return new SubscriptionForm(name,src,key,f.mode(),f.channel(),to,f.quiet(),f.enabled());
    }
    public List<RssSubscription> list(){return db.query("select * from rss_subscription where deleted=false order by id",SUB);}
    public RssSubscription subscription(long id){return db.query("select * from rss_subscription where id=? and deleted=false",SUB,id).stream().findFirst().orElseThrow(ManagementError::missing);}
    private RssSubscription locked(long id){return db.query("select * from rss_subscription where id=? and deleted=false for update",SUB,id).stream().findFirst().orElseThrow(ManagementError::missing);}
    @Transactional public RssSubscription save(Long id,SubscriptionForm input){
        var f=valid(input);String key=RssRules.hash(f.sourceId(),f.channel(),f.receiver(),f.mode());
        try {
            if(id==null){
                // Serialize capacity check for a source, including two concurrent first subscribers.
                var src=settings.sources().stream().filter(s->s.id().equals(f.sourceId())).findFirst().orElseThrow();
                db.update("insert into rss_sub_guard(source_id) values(?) on duplicate key update source_id=source_id",src.id());
                db.queryForObject("select source_id from rss_sub_guard where source_id=? for update",String.class,src.id());
                if(db.queryForObject("select count(*) from rss_subscription where source_id=? and deleted=false",Integer.class,src.id())>=100)
                    throw conflict("每个源最多 100 条订阅");
                var kh=new GeneratedKeyHolder(); db.update(conn->{
                    var s=conn.prepareStatement("insert into rss_subscription(name,source_id,keyword_text,mode_name,channel,receiver,quiet,enabled,deleted,target_key) values(?,?,?,?,?,?,?,?,false,?)",Statement.RETURN_GENERATED_KEYS);
                    s.setString(1,f.name());s.setString(2,f.sourceId());s.setString(3,f.keyword());s.setString(4,f.mode());s.setString(5,f.channel());s.setString(6,f.receiver());s.setBoolean(7,f.quiet());s.setBoolean(8,f.enabled());s.setString(9,key);return s;
                },kh);id=Objects.requireNonNull(kh.getKey()).longValue();
            }else{
                var old=locked(id);
                if(!old.sourceId().equals(f.sourceId()))throw invalid("sourceId","换源请新建订阅；不重用原规则的投递标识");
                boolean rulesChanged=!old.keyword().equals(f.keyword())||!old.channel().equals(f.channel())||!old.mode().equals(f.mode())||!old.receiver().equals(f.receiver())||old.quiet()!=f.quiet();
                if(old.enabled()&&!f.enabled()||rulesChanged)cancelPending(id);
                db.update("update rss_subscription set name=?,keyword_text=?,mode_name=?,channel=?,receiver=?,quiet=?,enabled=?,target_key=? where id=?",
                        f.name(),f.keyword(),f.mode(),f.channel(),f.receiver(),f.quiet(),f.enabled(),key,id);
            }
        }catch(DuplicateKeyException dup){throw conflict("该源、接收者、渠道及投递模式已存在订阅");}
        return subscription(id);
    }
    private void cancelPending(long id){
        db.update("update rss_outbox set state='CANCELLED' where subscription_id=? and state in ('PENDING','REJECTED')",id);
        db.update("delete from rss_digest_member where subscription_id=?",id);
    }
    @Transactional public void delete(long id){locked(id);cancelPending(id);db.update("update rss_subscription set deleted=true,enabled=false,target_key=null where id=?",id);}
    private String payload(String id,RssSubscription s,String subject,String body) {
        Map<String,Object> p=new LinkedHashMap<>();
        p.put("messageId",id);p.put("channel",s.channel());p.put("templateId",890001L);p.put("messageType",s.mode().equals("DAILY")?"SUMMARY":"REALTIME");
        if(s.channel().equals("EMAIL")){p.put("receiver",s.receiver());p.put("subject",RssRules.cut(RssRules.oneLine(subject),250));p.put("body",RssRules.cut(body,7600));}
        else{p.put("targetAlias",s.receiver());p.put("text",RssRules.cut(subject+"\n"+body,4000));}
        try{return mapper.writeValueAsString(p);}catch(java.io.IOException e){throw new IllegalStateException(e);}
    }
    private void enqueue(RssSubscription s,String biz,String subject,String body,int count,long now){
        String id=RssRules.hash(Long.toString(s.id()),biz);
        db.update("insert into rss_outbox(message_id,subscription_id,business_key,mode_name,channel,receiver,payload,state,item_count,created_ms,due_ms,attempts) values(?,?,?,?,?,?,?,'PENDING',?,?,?,0)",
                id,s.id(),biz,s.mode(),s.channel(),s.receiver(),payload(id,s,subject,body),count,now,RssRules.due(now,s.quiet()));
    }
    /** Called inside the ingestion transaction, for genuinely new items only. Cache rule selection once per fetched document. */
    public List<RssSubscription> activeForIngest(String src){return db.query("select * from rss_subscription where source_id=? and deleted=false and enabled=true order by id for update",SUB,src);}
    public void onItem(List<RssSubscription> active,String source,String hash,String title,String link,String summary,long now){
        for(var s:active){
            if(!RssRules.matches(s.keyword(),title,summary))continue;
            if(s.mode().equals("REALTIME")){
                String heading=RssRules.oneLine(title);if(heading.isBlank())heading="RSS 更新："+source;
                String body=heading+"\n"+(summary==null?"":RssRules.cut(summary,3500))+"\n"+RssRules.cut(link,1600);
                enqueue(s,"i:"+hash,heading,body,1,now);
            }else{
                LocalDate day=Instant.ofEpochMilli(now).atZone(RssRules.ZONE).toLocalDate();
                if(db.queryForObject("select count(*) from rss_outbox where subscription_id=? and business_key=?",Integer.class,s.id(),"d:"+day)>0)day=day.plusDays(1);
                db.update("insert into rss_digest_member(subscription_id,item_hash,bucket_date,title,link,collected_ms) values(?,?,?,?,?,?)",s.id(),hash,java.sql.Date.valueOf(day),RssRules.cut(title,512),RssRules.cut(link,4000),now);
            }
        }
    }
    public List<RssDelivery> deliveries(Long sub,int limit){
        if(limit<1||limit>100)throw invalid("limit","数量应为 1 到 100");
        if(sub!=null)return db.query("select * from rss_outbox where subscription_id=? order by created_ms desc,message_id limit ?",ROW,sub,limit);
        return db.query("select * from rss_outbox order by created_ms desc,message_id limit ?",ROW,limit);
    }
    @Transactional public RssDelivery retry(String id){
        var found=db.query("select * from rss_outbox where message_id=?",ROW,id);if(found.isEmpty())throw missing();
        var sub=locked(found.get(0).subscriptionId());
        if(!sub.enabled()||db.update("update rss_outbox set state='PENDING',due_ms=? where message_id=? and state='REJECTED'",RssRules.due(now(),sub.quiet()),id)!=1)
            throw conflict("只可重新提交已确认未受理且订阅仍有效的记录");
        return db.queryForObject("select * from rss_outbox where message_id=?",ROW,id);
    }
    record Digest(long sub,LocalDate day){}
    List<Digest> candidates(LocalDate cutoff){return db.query("select distinct subscription_id,bucket_date from rss_digest_member where bucket_date<=? order by bucket_date,subscription_id limit 100",(r,n)->new Digest(r.getLong(1),r.getDate(2).toLocalDate()),java.sql.Date.valueOf(cutoff));}
    @Transactional public boolean closeDigest(Digest d){
        var locked=db.query("select * from rss_subscription where id=? and enabled=true and deleted=false for update",SUB,d.sub());
        if(locked.isEmpty())return false;var sub=locked.get(0);var day=java.sql.Date.valueOf(d.day());
        int count=db.queryForObject("select count(*) from rss_digest_member where subscription_id=? and bucket_date=?",Integer.class,d.sub(),day);
        if(count==0)return false;
        var lines=db.query("select title,link from rss_digest_member where subscription_id=? and bucket_date=? order by collected_ms,item_hash limit 20",(r,n)->"• "+RssRules.cut(RssRules.oneLine(r.getString(1)),120)+" "+RssRules.cut(r.getString(2),160),sub.id(),day);
        var title="RSS 日报 "+d.day()+" · "+count+" 条";String body=String.join("\n",lines)+(count>lines.size()?"\n另有 "+(count-lines.size())+" 条，完整内容请查看采集页面。":"");
        enqueue(sub,"d:"+d.day(),title,body,count,now());db.update("delete from rss_digest_member where subscription_id=? and bucket_date=?",d.sub(),day);return true;
    }
    int expire(long now,String ch){return db.update("update rss_outbox set state='UNKNOWN' where channel=? and state='SUBMITTING' and started_ms<?",ch,now-300000);}
    List<String> due(String ch,long now){return db.queryForList("select message_id from rss_outbox where channel=? and state='PENDING' and due_ms<=? order by due_ms,message_id limit 100",String.class,ch,now);}
    record Prepared(String id,String channel,String payload){}
    @Transactional public Prepared claim(String id){
        // Match edit/disable lock ordering. No external call inside the DB transaction.
        var candidates=db.query("select subscription_id from rss_outbox where message_id=?",(r,n)->r.getLong(1),id);
        if(candidates.isEmpty())return null;var sub=db.query("select * from rss_subscription where id=? and enabled=true and deleted=false for update",SUB,candidates.get(0));
        if(sub.isEmpty())return null;
        long now=now();var rows=db.query("select payload,channel,due_ms from rss_outbox where message_id=? and state='PENDING' for update",(r,n)->new Object[]{r.getString(1),r.getString(2),r.getLong(3)},id);
        if(rows.isEmpty()||(long)rows.get(0)[2]>now)return null;
        long actualDue=RssRules.due(now,sub.get(0).quiet());
        if(actualDue>now){db.update("update rss_outbox set due_ms=? where message_id=?",actualDue,id);return null;}
        db.update("update rss_outbox set state='SUBMITTING',started_ms=?,attempts=attempts+1 where message_id=?",now,id);
        return new Prepared(id,(String)rows.get(0)[1],(String)rows.get(0)[0]);
    }
    void finish(String id,String state){if(db.update("update rss_outbox set state=? where message_id=? and state='SUBMITTING'",state,id)!=1)throw conflict("发布结果待核对，请查原消息 ID");}
}
