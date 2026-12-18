package com.rssaustin.push.management.service.impl;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.push.cron.service.*;
import com.rssaustin.push.management.dao.ManagementStore;
import com.rssaustin.push.management.dao.RunLedger;
import com.rssaustin.push.management.dto.ManagementInput.*;
import com.rssaustin.push.management.dto.ManagementOutput.*;
import com.rssaustin.push.management.entity.*;
import com.rssaustin.push.management.mapper.DeliveryMapper;
import com.rssaustin.push.management.service.*;
import com.rssaustin.push.management.util.*;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import java.time.*;
import java.util.*;
import static com.rssaustin.push.management.service.ManagementError.*;

@Service
public class SqlManagementService implements ManagementService, TemplateDispatchService {
    private final RunLedger ledger; private final ManagementStore db; private final JobAdminService admin; private final DeliveryMapper traces;
    private final ChannelEvidence evidence; private final ChannelSubmission channel; private final ObjectMapper json; private final TransactionTemplate tx;
    private static final ZoneId NIGHT_ZONE=ZoneId.of("Asia/Shanghai");
    public SqlManagementService(ManagementStore db,JobAdminService admin,DeliveryMapper traces,ChannelEvidence evidence,ChannelSubmission channel,ObjectMapper json,TransactionTemplate tx,RunLedger ledger){
        this.ledger=ledger;
        this.db=db;this.evidence=evidence;this.admin=admin;this.traces=traces;this.channel=channel;this.json=json;this.tx=tx;
    }
    private static String text(String s,String field,int max,boolean optional){
        if(s==null)s="";if((!optional&&s.isBlank())||s.length()>max)throw invalid(field,"字段缺失或过长："+field);return s;
    }
    private static String choice(String value,String field,String... allowed){
        if(value==null||!Arrays.asList(allowed).contains(value))throw invalid(field,"不支持的选项："+field);return value;
    }
    public List<Account> accounts(String q){return db.accounts(text(q,"q",96,true));}
    public Account account(long id){return db.account(id);}
    @Transactional public Account save(Long id,AccountForm f){
        text(f.name(),"name",96,false); choice(f.channel(),"channel","EMAIL","FEISHU");
        if(!(f.channel().equals("EMAIL")?"qq-smtp":"feishu-webhook").equals(f.configRef()))throw invalid("configRef","使用部署配置引用，不接受凭据或 URL");
        if(id==null)id=db.add(f);else{
            var old=db.account(id);if(!old.channel().equals(f.channel())&&db.accountUsed(id))throw conflict("账号已被模板引用，不能切换渠道");
            db.edit(id,f);
        }return db.account(id);
    }
    @Transactional public void deleteAccount(long id){if(db.accountUsed(id))throw conflict("账号已被模板引用");db.deleteAccount(id);}
    public List<Template> templates(String q){return db.templates(text(q,"q",96,true));}
    public Template template(long id){return db.template(id);}
    private TemplateForm validate(TemplateForm f){
        text(f.name(),"name",96,false);String owner=text(f.owner(),"owner",96,true);
        choice(f.mode(),"mode","REALTIME","SCHEDULED");choice(f.category(),"category","NOTICE","MARKETING","OTP");
        choice(f.shield(),"shield","NONE","BLOCK","DEFER");choice(f.channel(),"channel","EMAIL","FEISHU");
        choice(f.receiverType(),"receiverType",f.channel().equals("EMAIL")?"EMAIL":"ALIAS");
        if(f.accountId()==null||!db.account(f.accountId()).channel().equals(f.channel()))throw invalid("accountId","请选择相同渠道的账号");
        String subject=text(f.subject(),"subject",256,!f.channel().equals("EMAIL"));text(f.body(),"body",8000,false);
        if(subject.contains("\r")||subject.contains("\n"))throw invalid("subject","标题不能包含换行");
        TemplateText.keys(subject);TemplateText.keys(f.body());
        String cron=f.mode().equals("SCHEDULED")?text(f.cron(),"cron",128,false).trim():null;
        return new TemplateForm(f.name(),owner,f.receiverType(),f.category(),f.shield(),f.mode(),f.channel(),f.accountId(),subject,f.body(),cron);
    }
    @Transactional public Template save(Long id,TemplateForm input){
        var f=validate(input); Template old=id==null?null:db.lock(id);
        if(id==null)id=db.add(f);else{
            if(!old.status().equals("ACTIVE"))throw conflict("已撤回的模板不可修改，请复制新建");
            // Existing audience may not satisfy a new schema, channel or recipient type.
            if(!old.channel().equals(f.channel())||!keys(old.subject(),old.body()).equals(keys(f.subject(),f.body()))
                 ||!old.mode().equals(f.mode()))db.clearAudience(id,null);
            db.edit(id,f);
        }
        Integer job=old==null?null:old.xxlJobId();
        if(f.mode().equals("SCHEDULED")){
            if(job==null)db.job(id,admin.create(id,f.name(),f.cron()));
            else admin.update(job,id,f.name(),f.cron());
        }else if(job!=null){checkedJob(id,job);admin.remove(job);db.job(id,null);}
        return db.template(id);
    }
    @Transactional public Template copy(long id){
        var t=db.template(id);var name=t.name().substring(0,Math.min(89,t.name().length()))+"（副本）";
        return save(null,new TemplateForm(name,t.owner(),t.receiverType(),t.category(),t.shield(),t.mode(),t.channel(),t.accountId(),t.subject(),t.body(),
                t.xxlJobId()==null?null:admin.get(t.xxlJobId()).cron()));
    }
    @Transactional public void delete(long id){var t=db.lock(id);if(t.xxlJobId()!=null){checkedJob(id,t.xxlJobId());admin.remove(t.xxlJobId());}db.delete(id);}
    public void batchDelete(List<Long> ids){
        if(ids==null||ids.isEmpty()||ids.size()>100||ids.contains(null))throw invalid("ids","选择 1–100 个模板");
        var unique=new LinkedHashSet<>(ids);unique.forEach(db::template);
        // Commit each Admin+local deletion pair independently; a failed remote operation never rolls back already applied remote deletes.
        for(long id:unique)tx.executeWithoutResult(s->delete(id));
    }
    @Transactional public Template recall(long id){var t=db.lock(id);if("RECALLED".equals(t.status()))return t;
        if(t.xxlJobId()!=null){checkedJob(id,t.xxlJobId());admin.stop(t.xxlJobId());}db.recall(id);return db.template(id);}
    private static Set<String> keys(String subject,String body){var keys=new LinkedHashSet<>(TemplateText.keys(subject));keys.addAll(TemplateText.keys(body));return keys;}
    private void validateReceiver(String channel,String receiver){
        text(receiver,"receiver",254,false);
        if(channel.equals("EMAIL")?!receiver.matches("^[^\\s@,;<>]+@[^\\s@,;<>]+\\.[^\\s@,;<>]+$"):!receiver.matches("[a-z][a-z0-9-]{0,39}"))
            throw invalid("receiver","需要单一邮箱地址或已批准的群别名");
    }
    private String encode(Object obj){try{return json.writeValueAsString(obj);}catch(java.io.IOException e){throw new IllegalStateException("序列化失败",e);}}
    private Map<String,String> decode(String value){try{return json.readValue(value,new TypeReference<Map<String,String>>(){});}catch(java.io.IOException e){throw new IllegalStateException("无效人群数据",e);}}
    @Transactional public Audience saveAudience(long id,String file,byte[] bytes){
        var t=db.lock(id); if(!t.mode().equals("SCHEDULED")||!t.status().equals("ACTIVE"))throw conflict("仅有效定时模板接受人群");
        var rows=AudienceCsv.parse(bytes,keys(t.subject(),t.body()));
        String name=text(file,"file",128,false);if(!name.toLowerCase(Locale.ROOT).endsWith(".csv")||name.matches(".*[/\\\\\\p{Cntrl}].*"))throw invalid("file","文件名不正确");
        db.clearAudience(id,name);int i=0;for(var r:rows){validateReceiver(t.channel(),r.receiver());db.addRow(id,++i,r.receiver(),encode(r.variables()));}
        return db.audience(id);
    }
    public Audience audience(long id){db.template(id);return db.audience(id);}
    public JobSnapshot schedule(long id){var t=db.template(id);if(t.xxlJobId()==null)throw conflict("实时模板没有调度任务");return checkedJob(id,t.xxlJobId());}
    public void control(long id,String action){
        var t=db.template(id);if(t.xxlJobId()==null)throw conflict("无关联调度任务");
        if(!action.equals("stop")&&(!t.status().equals("ACTIVE")||db.audience(id).rows()==0))throw conflict("需有效模板及已上传的人群 CSV");
        var snapshot=checkedJob(id,t.xxlJobId());
        switch(action){case "start"->{if("0".equals(snapshot.cron()))throw conflict("按需任务只能手动触发");admin.start(t.xxlJobId());}case "stop"->admin.stop(t.xxlJobId());case "trigger"->admin.trigger(t.xxlJobId());default->throw invalid("action","未知操作");}
    }
    private record Prepared(String id,String channel,String payload,Delivery immediate){}
    private Prepared prepare(long tid,TestForm sample,String id,boolean batch){
        var t=db.lock(tid);if(!"ACTIVE".equals(t.status()))throw conflict("模板已撤回");
        validateReceiver(t.channel(),sample.receiver());var vars=sample.variables()==null?Map.<String,String>of():sample.variables();
        String subject=TemplateText.render(t.subject(),vars), body=TemplateText.render(t.body(),vars);
        text(subject,"subject",256,!t.channel().equals("EMAIL"));text(body,"body",8000,false);
        if(subject.contains("\r")||subject.contains("\n"))throw invalid("subject","标题不能包含换行");
        var raw=new LinkedHashMap<String,Object>();
        raw.put("messageId",id);raw.put("templateId",tid);raw.put("channel",t.channel());raw.put("messageType","REALTIME");
        if(t.channel().equals("EMAIL")){raw.put("receiver",sample.receiver());raw.put("subject",subject);raw.put("body",body);}
        else{raw.put("targetAlias",sample.receiver());raw.put("text",body);}
        String payload=encode(raw);var now=ZonedDateTime.now(NIGHT_ZONE);var h=now.getHour();boolean night=h>=22||h<9;
        String status=batch?"READY":"SUBMITTING";Long due=null;String reason="";
        if(night&&!t.shield().equals("NONE")){
            if(t.shield().equals("BLOCK")){status="FILTERED";reason="夜间屏蔽，未提交";}
            else {status="DEFERRED";due=now.toLocalDate().plusDays(h>=22?1:0).atTime(9,0).atZone(NIGHT_ZONE).toInstant().toEpochMilli();reason="等待次日或当日 09:00 后的释放任务";}
        }
        db.delivery(id,tid,t.channel(),sample.receiver(),status,now.toInstant().toEpochMilli(),due,status.equals("READY")||status.equals("DEFERRED")?payload:null);
        if(status.equals("SUBMITTING"))ledger.stamp(id);
        return new Prepared(id,t.channel(),payload,status.equals("SUBMITTING")?null:new Delivery(id,status,reason));
    }
    public Delivery test(long id,TestForm sample){
        var p=Objects.requireNonNull(tx.execute(s->prepare(id,sample,UUID.randomUUID().toString(),false)));
        if(p.immediate()!=null)return p.immediate();
        var result=channel.publish(p.id(),p.channel(),p.payload());db.outcome(p.id(),result.status());return result;
    }
    /** A fresh invocation from Java starts a new campaign. An XXL callback supplies its stable log ID. */
    public void dispatch(long id){dispatch(id,"manual-"+UUID.randomUUID());}
    public void dispatch(long id,String runKey){
        snapshotRun(id,runKey);
        resume(id,runKey);
        if (ledger.rows(id,runKey).stream().anyMatch(row->Set.of("UNKNOWN","REJECTED","SUBMITTING","READY").contains(row.state())))
            throw conflict("批次 "+runKey+" 有未确认的行；不要重新触发整批，请查看执行明细");
    }
    public void snapshotRun(long id,String runKey){
        checkKey(runKey);
        tx.executeWithoutResult(s->{
            var t=db.lock(id);
            if (!t.mode().equals("SCHEDULED")||!t.status().equals("ACTIVE")) throw conflict("模板不可调度");
            if (ledger.exists(id,runKey)) return;
            var input=db.rows(id);
            if (input.isEmpty())throw conflict("未配置接收人群");
            // Atomically freeze recipients, rendered bytes and stable message IDs before any external side effect.
            ledger.add(id,runKey,input.size());int no=0;
            for(var row:input) {
                ++no;
                String stable=UUID.nameUUIDFromBytes((id+":"+runKey+":"+no).getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
                prepare(id,new TestForm(row.receiver(),decode(row.json())),stable,true);
                ledger.member(id,runKey,no,stable);
            }
        });
    }
    private static void checkKey(String key){if(key==null||!key.matches("[a-zA-Z0-9_-]{1,80}"))throw invalid("runKey","批次标识无效");}
    public List<RunLedger.Run> runs(long id,int limit){if(limit<1||limit>100)throw invalid("limit","允许 1–100 条");return ledger.runs(id,limit);}
    public List<RunLedger.Row> rows(long id,String key){checkKey(key);return ledger.rows(id,key);}
    public int resume(long id,String key){
        int processed=0;
        for(var row:rows(id,key))if("READY".equals(row.state())&&submitRow(id,key,row.rowNo(),"READY")!=null)processed++;
        return processed;
    }
    public Delivery retry(long id,String key,int row){
        checkKey(key);var delivered=submitRow(id,key,row,"REJECTED");
        if(delivered==null)throw conflict("仅可重试明确拒绝的明细；未重发");return delivered;
    }
    private Delivery submitRow(long id,String key,int row,String expected){
        var packet=tx.execute(s->{
            var t=db.lock(id);if (!t.mode().equals("SCHEDULED")||!t.status().equals("ACTIVE"))throw conflict("模板不可调度");
            return ledger.acquire(id,key,row,expected);
        });
        if(packet==null)return null;
        // Commit claim before Kafka. A crash/timeout after this point means UNKNOWN, never automatic replay.
        var delivery=channel.publish(packet.id(),packet.channel(),packet.payload());
        db.outcome(packet.id(),delivery.status());return delivery;
    }
    public int markStale(){return Objects.requireNonNull(tx.execute(s->ledger.stale()));}
    public record ScheduleDifference(String kind,Long templateId,Integer jobId,String executorParam){}
    public List<ScheduleDifference> reconcileSchedules(){
        // Read the complete Admin snapshot first. Unavailability is an error, never an empty/healthy result.
        var jobs=admin.list();var local=ledger.bindings();
        var jobById=new HashMap<Integer,JobSnapshot>();for(var job:jobs)jobById.put(job.id(),job);
        var linked=new HashSet<Integer>();var out=new ArrayList<ScheduleDifference>();
        for(var t:local){
            var j=t.jobId()==null?null:jobById.get(t.jobId());String kind;
            if(t.jobId()==null)kind="UNBOUND_TEMPLATE";
            else if(j==null)kind="MISSING_JOB";
            else if(j.executorParam()==null)kind="UNVERIFIED_PARAM";
            else if(!Long.toString(t.templateId()).equals(j.executorParam()))kind="WRONG_TEMPLATE";
            else kind=null;
            if(t.jobId()!=null)linked.add(t.jobId());
            if(kind!=null)out.add(new ScheduleDifference(kind,t.templateId(),t.jobId(),j==null?null:j.executorParam()));
        }
        for(var j:jobs)if(!linked.contains(j.id()))out.add(new ScheduleDifference("ORPHAN_JOB",null,j.id(),j.executorParam()));
        return out;
    }
    /** Only link an explicitly chosen, unique, already-owned Admin job. Never create/start/delete one. */
    public void repairBinding(long templateId,int candidateId){
        var jobs=admin.list();
        var matches=jobs.stream().filter(j->Long.toString(templateId).equals(j.executorParam())).toList();
        if(matches.size()!=1||matches.get(0).id()!=candidateId)throw conflict("不能唯一核对该模板的调度任务");
        tx.executeWithoutResult(s->{
            var t=db.lock(templateId);
            if(!"SCHEDULED".equals(t.mode())||!"ACTIVE".equals(t.status()))throw conflict("只能重新关联有效的定时模板");
            if(t.xxlJobId()!=null&&!t.xxlJobId().equals(candidateId)&&jobs.stream().anyMatch(j->j.id()==t.xxlJobId()))
                throw conflict("原映射仍指向存在的任务，需要人工核对");
            if(ledger.bindings().stream().anyMatch(b->b.templateId()!=templateId&&Objects.equals(b.jobId(),candidateId)))
                throw conflict("候选任务已被另一模板引用");
            db.job(templateId,candidateId);
        });
    }
    private JobSnapshot checkedJob(long templateId,int jobId){
        var j=admin.get(jobId);if(j==null||j.id()!=jobId||(j.executorParam()!=null&&!Long.toString(templateId).equals(j.executorParam())))
            throw conflict("任务与模板的映射不一致，未执行操作");return j;
    }
    public void releaseDeferred(){
        int failures=0;
        for(var item:db.due(System.currentTimeMillis())){
            if(!Boolean.TRUE.equals(tx.execute(s->{if(!db.claim(item.id()))return false;ledger.stamp(item.id());return true;})))continue;
            // Claim is committed before submitting: never resend an uncertain external side effect after a crash.
            var result=channel.publish(item.id(),item.channel(),item.payload());db.outcome(item.id(),result.status());
            if(!result.status().equals("KAFKA_ACCEPTED"))failures++;
        }
        if(failures>0)throw conflict("部分延期消息未受理，请检查追踪");
    }
    public TraceResult trace(Long id,String receiver,String channel,LocalDate date){
        if(date==null)date=LocalDate.now(ZoneOffset.UTC);
        if(id!=null&&id<1)throw invalid("templateId","模板 ID 必须为正数");
        var from=date.atStartOfDay(ZoneOffset.UTC).toInstant();var rows=traces.trace(id,receiver,channel,from.toEpochMilli(),from.plus(Duration.ofDays(1)).toEpochMilli());
        var counts=new LinkedHashMap<String,Long>();for(var r:rows)counts.merge(r.stage(),1L,Long::sum);
        var observed=evidence.enrich(rows);var channels=new LinkedHashMap<String,Long>();
        for(var r:observed)channels.merge(r.channelEvidence(),1L,Long::sum);
        return new TraceResult(id,date.toString(),counts,channels,observed);
    }
}
