package com.rssaustin.push.management.config;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.net.URI;
import java.util.Set;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/** No cross-origin management (even multipart writes), forwarded headers or remote clients. */
@Component
public class ManagementLocalGuard extends OncePerRequestFilter {
    private static final Set<String> LOCAL=Set.of("127.0.0.1","localhost","::1","[::1]","0:0:0:0:0:0:0:1");
    @Override protected boolean shouldNotFilter(HttpServletRequest r){
        String path=r.getServletPath();
        return !path.startsWith("/api/manage/")&&!r.getRequestURI().startsWith(r.getContextPath()+"/api/manage/");
    }
    @Override protected void doFilterInternal(HttpServletRequest r,HttpServletResponse s,FilterChain chain)throws ServletException,IOException{
        String origin=r.getHeader("Origin");
        boolean ok=LOCAL.contains(r.getRemoteAddr())&&LOCAL.contains(r.getServerName())&&r.getHeader("Forwarded")==null
                &&r.getHeader("X-Forwarded-For")==null&&r.getHeader("X-Forwarded-Host")==null
                &&!"cross-site".equalsIgnoreCase(r.getHeader("Sec-Fetch-Site"));
        if(origin!=null){
            try{
                var uri=URI.create(origin);int port=uri.getPort()<0?("https".equals(uri.getScheme())?443:80):uri.getPort();
                ok=ok&&r.getScheme().equals(uri.getScheme())&&r.getServerName().equalsIgnoreCase(uri.getHost())&&r.getServerPort()==port;
            }catch(IllegalArgumentException e){ok=false;}
        }else if(!Set.of("GET","HEAD","OPTIONS").contains(r.getMethod())&&r.getContentType()!=null&&r.getContentType().startsWith("multipart/")
                &&!("same-origin".equalsIgnoreCase(r.getHeader("Sec-Fetch-Site"))||"RSS-Austin".equals(r.getHeader("X-RSS-Client")))){
            // Nonbrowser multipart clients must opt in with X-RSS-Client; cross-origin browser forms cannot add it.
            ok=false;
        }
        if(!ok){s.sendError(403,"Management requires direct local same-origin access");return;}
        chain.doFilter(r,s);
    }
}
