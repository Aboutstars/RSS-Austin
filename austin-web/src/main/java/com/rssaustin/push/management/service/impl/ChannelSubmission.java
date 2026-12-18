package com.rssaustin.push.management.service.impl;

import com.rssaustin.send.web.*;
import com.rssaustin.send.application.SendApplicationService;
import com.rssaustin.push.feishu.*;
import com.rssaustin.push.management.dto.ManagementOutput.Delivery;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Component;
import java.util.*;

/** Reuses the deployment's existing allowlisted sender, never reads or accepts provider secrets. */
@Component
public class ChannelSubmission {
    private final ObjectProvider<SendApplicationService> mail;
    private final ObjectProvider<FeishuSendService> feishu;
    private final Environment env;
    private final boolean real;
    public ChannelSubmission(ObjectProvider<SendApplicationService> mail,ObjectProvider<FeishuSendService> feishu,
                             Environment env,@Value("${rss.management.allow-real-send:false}") boolean real){
        this.mail=mail;this.feishu=feishu;this.env=env;this.real=real;
    }
    public Delivery publish(String id,String channel,String payload) {
        if(env.acceptsProfiles(Profiles.of("qq-smtp","feishu-webhook"))&&!real)
            return new Delivery(id,"REJECTED","真实外发未启用");
        try{
            byte[] bytes=payload.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            if(channel.equals("EMAIL")){
                var bean=mail.getIfAvailable();
                if(bean==null||env.acceptsProfiles(Profiles.of("feishu-webhook")))return new Delivery(id,"REJECTED","本部署未启用邮件通道");
                var state=bean.send(bytes).state().name();
                return result(id,state);
            }
            var bean=feishu.getIfAvailable();
            if(bean==null)return new Delivery(id,"REJECTED","本部署未启用飞书通道");
            var msg=FeishuMessage.request(bytes,System.currentTimeMillis());
            if(!FeishuWebhook.fits(msg.text()))return new Delivery(id,"REJECTED","飞书请求超过 20 KB");
            return result(id,bean.send(msg).state().name());
        }catch(InvalidSendRequestException invalid){return new Delivery(id,"REJECTED",invalid.getMessage());}
        catch(IllegalArgumentException invalid){return new Delivery(id,"REJECTED","渠道拒绝目标或请求参数");}
        catch(RuntimeException unknown){return new Delivery(id,"UNKNOWN","发布结果不明，请勿自动重发");}
    }
    private Delivery result(String id,String state){
        return switch(state){
            case "ACCEPTED" -> new Delivery(id,"KAFKA_ACCEPTED","Kafka 已受理，不代表实际送达");
            case "REJECTED" -> new Delivery(id,"REJECTED","发布未受理");
            default -> new Delivery(id,"UNKNOWN","发布结果不明，请勿自动重发");
        };
    }
}
