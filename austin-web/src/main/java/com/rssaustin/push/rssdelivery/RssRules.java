package com.rssaustin.push.rssdelivery;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.Normalizer;
import java.time.*;
import java.util.*;

final class RssRules {
    static final ZoneId ZONE=ZoneId.of("Asia/Shanghai");
    static boolean matches(String keyword,String title,String summary){
        return fold(title).contains(fold(keyword)) || fold(summary).contains(fold(keyword));
    }
    private static String fold(String text){
        return Normalizer.normalize(text==null?"":text,Normalizer.Form.NFKC).toLowerCase(Locale.ROOT);
    }
    static long due(long now,boolean quiet){
        if(!quiet)return now;
        var t=Instant.ofEpochMilli(now).atZone(ZONE);
        if(t.getHour()>=9 && t.getHour()<22)return now;
        return t.toLocalDate().plusDays(t.getHour()>=22?1:0).atTime(9,0).atZone(ZONE).toInstant().toEpochMilli();
    }
    static String hash(String... parts){
        try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(String.join("\0",parts).getBytes(StandardCharsets.UTF_8)));}
        catch(NoSuchAlgorithmException e){throw new IllegalStateException(e);}
    }
    static String cut(String s,int limit){
        if(s==null)return "";
        if(s.length()<=limit)return s;
        return s.substring(0,Character.isHighSurrogate(s.charAt(limit-1))?limit-1:limit);
    }
    static String oneLine(String s){return s==null?"":s.replace('\n',' ').replace('\r',' ').strip();}
}
