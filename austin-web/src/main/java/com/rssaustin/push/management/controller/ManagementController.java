package com.rssaustin.push.management.controller;

import com.rssaustin.push.management.entity.*;
import com.rssaustin.push.management.dto.ManagementInput.*;
import com.rssaustin.push.management.dto.ManagementOutput.*;
import com.rssaustin.push.management.service.*;
import com.rssaustin.push.cron.service.JobSnapshot;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import java.io.IOException;
import java.time.LocalDate;
import java.util.*;
import static com.rssaustin.push.management.service.ManagementError.invalid;

@RestController
@RequestMapping("/api/manage")
public class ManagementController {
    private final ManagementService service;
    public ManagementController(ManagementService service){this.service=service;}
    @GetMapping("/accounts") public List<Account> accounts(@RequestParam(defaultValue="") String q){return service.accounts(q);}
    @GetMapping("/accounts/{id}") public Account account(@PathVariable long id){return service.account(id);}
    @PostMapping("/accounts") public Account addAccount(@RequestBody AccountForm f){return service.save(null,f);}
    @PutMapping("/accounts/{id}") public Account editAccount(@PathVariable long id,@RequestBody AccountForm f){return service.save(id,f);}
    @DeleteMapping("/accounts/{id}") public ResponseEntity<Void> deleteAccount(@PathVariable long id){service.deleteAccount(id);return ResponseEntity.noContent().build();}
    @GetMapping("/templates") public List<Template> templates(@RequestParam(defaultValue="") String q){return service.templates(q);}
    @GetMapping("/templates/{id}") public Template template(@PathVariable long id){return service.template(id);}
    @PostMapping("/templates") public Template addTemplate(@RequestBody TemplateForm f){return service.save(null,f);}
    @PutMapping("/templates/{id}") public Template editTemplate(@PathVariable long id,@RequestBody TemplateForm f){return service.save(id,f);}
    @DeleteMapping("/templates/{id}") public ResponseEntity<Void> delete(@PathVariable long id){service.delete(id);return ResponseEntity.noContent().build();}
    @PostMapping("/templates/batch-delete") public ResponseEntity<Void> batch(@RequestBody Batch b){service.batchDelete(b.ids());return ResponseEntity.noContent().build();}
    @PostMapping("/templates/{id}/copy") public Template copy(@PathVariable long id){return service.copy(id);}
    @PostMapping("/templates/{id}/recall") public Template recall(@PathVariable long id){return service.recall(id);}
    @PostMapping("/templates/{id}/test") public ResponseEntity<Delivery> test(@PathVariable long id,@RequestBody TestForm f){
        var res=service.test(id,f);int code=switch(res.status()){case "KAFKA_ACCEPTED"->202;case "REJECTED"->503;case "UNKNOWN"->502;default->200;};
        return ResponseEntity.status(code).body(res);
    }
    @GetMapping("/templates/{id}/audience") public Audience audience(@PathVariable long id){return service.audience(id);}
    @PostMapping(value="/templates/{id}/audience",consumes="multipart/form-data")
    public Audience upload(@PathVariable long id,@RequestPart("file") MultipartFile file)throws IOException{
        if(file.getSize()>1048576)throw invalid("file","CSV 最大 1 MiB");
        return service.saveAudience(id,file.getOriginalFilename(),file.getBytes());
    }
    @GetMapping("/templates/{id}/schedule") public JobSnapshot schedule(@PathVariable long id){return service.schedule(id);}
    @PostMapping("/templates/{id}/{action:start|stop|trigger}") public ResponseEntity<Void> control(@PathVariable long id,@PathVariable String action){service.control(id,action);return ResponseEntity.noContent().build();}
    @GetMapping("/traces/template") public TraceResult templateTrace(@RequestParam long templateId,@RequestParam(required=false) LocalDate date){return service.trace(templateId,null,null,date);}
    @GetMapping("/traces/user") public TraceResult userTrace(@RequestParam String receiver,@RequestParam(required=false) LocalDate date){
        if(receiver.isBlank())throw invalid("receiver","请输入接收者");return service.trace(null,receiver,null,date);
    }
    @GetMapping("/traces/sms") public TraceResult smsTrace(@RequestParam(required=false) String receiver,@RequestParam(required=false) LocalDate date){return service.trace(null,receiver,"SMS",date);}
}
