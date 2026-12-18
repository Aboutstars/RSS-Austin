package com.rssaustin.push.rssdelivery;

import com.rssaustin.push.management.service.ManagementError;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.*;

@RestController
@RequestMapping("/api/manage/rss")
public class RssSubscriptionController {
    private final RssDeliveryStore db;
    public RssSubscriptionController(RssDeliveryStore db){this.db=db;}
    @GetMapping("/subscriptions") public List<RssSubscription> all(){return db.list();}
    @GetMapping("/subscriptions/{id}") public RssSubscription one(@PathVariable long id){return db.subscription(id);}
    @PostMapping("/subscriptions") public RssSubscription create(@RequestBody SubscriptionForm f){return db.save(null,f);}
    @PutMapping("/subscriptions/{id}") public RssSubscription edit(@PathVariable long id,@RequestBody SubscriptionForm f){return db.save(id,f);}
    @DeleteMapping("/subscriptions/{id}") public ResponseEntity<Void> delete(@PathVariable long id){db.delete(id);return ResponseEntity.noContent().build();}
    @GetMapping("/deliveries") public List<RssDelivery> deliveries(@RequestParam(required=false) Long subscriptionId,@RequestParam(defaultValue="50") int limit){return db.deliveries(subscriptionId,limit);}
    @PostMapping("/deliveries/{id}/retry") public RssDelivery retry(@PathVariable String id){return db.retry(id);}
    @ExceptionHandler(ManagementError.class) public ResponseEntity<?> error(ManagementError ex){
        var body=new LinkedHashMap<String,Object>();body.put("message",ex.getMessage());body.put("error",ex.getMessage());if(ex.field!=null)body.put("field",ex.field);
        return ResponseEntity.status(ex.status).body(body);
    }
}
