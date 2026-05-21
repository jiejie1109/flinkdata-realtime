package com.dyj.realtime.dim.function;

import com.alibaba.fastjson.JSONObject;
import com.dyj.realtime.common.bean.TableProcessDim;
import com.dyj.realtime.common.constant.Constant;
import com.dyj.realtime.common.util.HbaseUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.hadoop.hbase.client.Connection;

/**
 * 将流中的数据同步到Hbase表中
 */
public class HbaseSinkFunction extends RichSinkFunction<Tuple2<JSONObject, TableProcessDim>> {
    private Connection hbaseconn;

    @Override
    public void open(Configuration parameters) throws Exception {
        hbaseconn = HbaseUtil.getHBaseConnection();
    }

    @Override
    public void close() throws Exception {
        HbaseUtil.closeHBaseConnection(hbaseconn);
    }

    // 将流式数据写入到Hbase中
    @Override
    public void invoke(Tuple2<JSONObject, TableProcessDim> tup, Context context) throws Exception {
        JSONObject jsonObject = tup.f0;
        TableProcessDim tableProcessDim = tup.f1;
        String type = jsonObject.getString("type");
        jsonObject.remove("type");

        // 获取操作的表名
        String sinkTable = tableProcessDim.getSinkTable();
        String rowkey = jsonObject.getString(tableProcessDim.getSinkRowKey());
        // 判断业务数据库的操作
        if ("delete".equals(type)) {
            // 业务维度表中进行的删除操作
            HbaseUtil.delRow(hbaseconn, Constant.HBASE_NAMESPACE, sinkTable, rowkey);
        } else {
            // 如果不是delete，可能有 insert update
            String sinkFamily = tableProcessDim.getSinkFamily();
            HbaseUtil.putRow(hbaseconn, Constant.HBASE_NAMESPACE, sinkTable, rowkey, sinkFamily, jsonObject);
        }
    }
}
