package com.rssaustin.push.management.service;
public class ManagementError extends RuntimeException {
    public final int status;
    public final String field;
    public ManagementError(int status,String field,String message) {super(message);this.status=status;this.field=field;}
    public static ManagementError invalid(String f,String m){return new ManagementError(400,f,m);}
    public static ManagementError conflict(String m){return new ManagementError(409,null,m);}
    public static ManagementError missing(){return new ManagementError(404,null,"记录不存在");}
}
