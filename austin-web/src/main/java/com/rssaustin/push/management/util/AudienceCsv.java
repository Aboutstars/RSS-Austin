package com.rssaustin.push.management.util;
import com.rssaustin.push.management.dto.ManagementInput.TestForm;
import static com.rssaustin.push.management.service.ManagementError.invalid;
import java.nio.ByteBuffer;
import java.nio.charset.*;
import java.util.*;
/** UTF-8 CSV, double-quoted fields and doubled delimiters; first column = userId. */
public final class AudienceCsv {
    private AudienceCsv() {}
    public static List<TestForm> parse(byte[] bytes,Set<String> required) {
        if(bytes.length>1024*1024) throw invalid("file","CSV 最大 1 MiB");
        String s;
        try{s=StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();}
        catch(CharacterCodingException e){throw invalid("file","CSV 必须使用 UTF-8");}
        if(s.startsWith("\uFEFF")) s=s.substring(1);
        var table=new ArrayList<List<String>>(); var row=new ArrayList<String>();var cell=new StringBuilder();
        boolean quoted=false,closed=false,open=false;
        for(int i=0;i<s.length();i++){
            char c=s.charAt(i);
            if(quoted){
                if(c=='"'){if(i+1<s.length()&&s.charAt(i+1)=='"'){cell.append('"');i++;}else{quoted=false;closed=true;}}
                else cell.append(c);
            }else if(c==','||c=='\r'||c=='\n'){
                row.add(cell.toString()); cell.setLength(0);closed=false;open=false;
                if(c!=','){
                    if(c=='\r'&&i+1<s.length()&&s.charAt(i+1)=='\n') i++;
                    table.add(row);row=new ArrayList<>();
                    if(table.size()>1001)throw invalid("file","最多 1000 行接收者");
                }
            }else if(closed)throw invalid("file","闭合引号后应为分隔符");
            else if(c=='"'){if(open)throw invalid("file","字段中引号须转义");quoted=true;open=true;}
            else{open=true;cell.append(c);}
            if(row.size()>64||cell.length()>8000)throw invalid("file","列数或字段超过限制");
        }
        if(quoted)throw invalid("file","CSV 引号未闭合");
        if(open||closed||!row.isEmpty()){row.add(cell.toString());table.add(row);}
        if(table.size()<2||table.size()>1001)throw invalid("file","需包含表头和 1–1000 行");
        var header=table.get(0);
        if(!"userId".equals(header.get(0))||header.size()!=new HashSet<>(header).size()||!header.containsAll(required)
            ||header.stream().anyMatch(h->!h.matches("[A-Za-z_][A-Za-z0-9_]{0,39}")))throw invalid("file","表头须以 userId 开头，包含所有变量且列名不重复");
        var out=new ArrayList<TestForm>();
        for(var r:table.subList(1,table.size())){
            if(r.size()!=header.size()||r.get(0).isBlank()||r.get(0).length()>254) throw invalid("file","接收者或列数无效");
            var vars=new LinkedHashMap<String,String>();for(int n=0;n<r.size();n++) vars.put(header.get(n),r.get(n));
            out.add(new TestForm(r.get(0),vars));
        }return out;
    }
}
