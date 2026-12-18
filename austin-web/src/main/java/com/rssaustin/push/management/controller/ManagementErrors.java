package com.rssaustin.push.management.controller;

import com.rssaustin.push.management.service.ManagementError;
import com.rssaustin.push.cron.service.JobAdminException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.*;
@RestControllerAdvice(assignableTypes={ManagementController.class,RecoveryController.class})
public class ManagementErrors {
    @ExceptionHandler(ManagementError.class)
    ResponseEntity<?> error(ManagementError x){
        var body=new LinkedHashMap<String,String>();body.put("error",x.getMessage());if(x.field!=null)body.put("field",x.field);
        return ResponseEntity.status(x.status).body(body);
    }
    @ExceptionHandler(DataIntegrityViolationException.class)
    ResponseEntity<?> integrity(){return ResponseEntity.status(409).body(Map.of("error","名称重复或记录仍被引用"));}
    @ExceptionHandler(JobAdminException.class)
    ResponseEntity<?> admin(JobAdminException e){return ResponseEntity.status(503).body(Map.of("error","XXL-JOB Admin 未确认操作，请在管理中心核对任务状态后再试"));}
}
