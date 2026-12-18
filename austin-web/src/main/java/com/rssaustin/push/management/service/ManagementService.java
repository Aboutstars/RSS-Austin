package com.rssaustin.push.management.service;

import com.rssaustin.push.management.entity.*;
import com.rssaustin.push.management.dto.ManagementInput.*;
import com.rssaustin.push.management.dto.ManagementOutput.*;
import com.rssaustin.push.cron.service.JobSnapshot;
import java.time.LocalDate;
import java.util.List;

public interface ManagementService {
    List<Account> accounts(String q); Account account(long id); Account save(Long id,AccountForm form); void deleteAccount(long id);
    List<Template> templates(String q); Template template(long id); Template save(Long id,TemplateForm form);
    Template copy(long id); void delete(long id); void batchDelete(List<Long> ids); Template recall(long id);
    Audience saveAudience(long id,String filename,byte[] csv); Audience audience(long id);
    Delivery test(long id,TestForm sample); JobSnapshot schedule(long id); void control(long id,String action);
    TraceResult trace(Long id,String receiver,String channel,LocalDate date);
}
