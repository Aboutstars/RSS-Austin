package com.rssaustin.push.management.util;
import java.util.*;
import java.util.regex.*;
import static com.rssaustin.push.management.service.ManagementError.invalid;
public final class TemplateText {
    private TemplateText() {}
    private static final Pattern VAR = Pattern.compile("\\{\\$([A-Za-z_][A-Za-z0-9_]{0,39})}");
    public static Set<String> keys(String input) {
        var out=new LinkedHashSet<String>(); var matcher=VAR.matcher(input);
        while(matcher.find()) out.add(matcher.group(1));
        if (VAR.matcher(input).replaceAll("").contains("{$")) throw invalid("body","占位符格式应为 {$name}");
        return out;
    }
    public static String render(String input,Map<String,String> vars) {
        var m=VAR.matcher(input);
        return m.replaceAll(match -> {
            var key=match.group(1); var value=vars.get(key);
            if(value==null) throw invalid("variables","缺少变量："+key);
            if(value.length()>8000) throw invalid("variables","变量值过长");
            return Matcher.quoteReplacement(value);
        });
    }
}
