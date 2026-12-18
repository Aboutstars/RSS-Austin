package com.rssaustin.push.management.mapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import java.util.List;
import com.rssaustin.push.management.dto.ManagementOutput.TraceRow;
@Mapper
public interface DeliveryMapper {
    List<TraceRow> trace(@Param("id") Long id,@Param("receiver") String receiver,
                         @Param("channel") String channel,@Param("from") long from,@Param("until") long until);
}
