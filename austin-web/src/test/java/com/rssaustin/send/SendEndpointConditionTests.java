package com.rssaustin.send;

import com.rssaustin.push.RssPushApplication;
import com.rssaustin.send.application.SendApplicationService;
import com.rssaustin.send.web.SendController;
import com.rssaustin.send.publish.MessagePublisher;
import com.rssaustin.send.support.ControlledMessagePublisher;

import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.junit.jupiter.api.Assertions.*;

class SendEndpointConditionTests {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void route(boolean enabled) {
        var runner = new WebApplicationContextRunner().withUserConfiguration(RssPushApplication.class);
        if (enabled) runner = runner.withBean(ControlledMessagePublisher.class);
        runner.run(context -> {
            assertTrue(context.isActive());
            for (var type : new Class<?>[]{MessagePublisher.class,SendApplicationService.class,SendController.class})
                assertEquals(enabled?1:0,context.getBeansOfType(type).size());
            var mappings = context.getBean(RequestMappingHandlerMapping.class).getHandlerMethods();
            assertEquals(enabled,mappings.keySet().stream().anyMatch(m -> m.getPatternValues().contains("/send")
                    && m.getMethodsCondition().getMethods().contains(RequestMethod.POST)));
            var mvc = MockMvcBuilders.webAppContextSetup(context).build();
            mvc.perform(post("/send").contentType("application/json")
                    .content(SendRequestParserTests.request("realtime").toString())).andExpect(status().is(enabled?202:404));
            if (enabled) {
                assertEquals(1,context.getBean(ControlledMessagePublisher.class).messages.size());
                assertEquals(3000,context.getBean(SendApplicationService.class).timeout().toMillis());
            }
        });
    }
}
