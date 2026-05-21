package com.dyj.realtime.dim.function;

import com.alibaba.fastjson.JSONObject;
import com.dyj.realtime.common.bean.TableProcessDim;
import com.dyj.realtime.common.constant.Constant;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.util.*;

/**
 * 主要处理主流处理数据和广播流关联逻辑
 */
public class TableProcessFunction extends BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject, TableProcessDim>> {
    // 声明广播状态描述器
    private MapStateDescriptor<String, TableProcessDim> mapStateDescriptor;
    private Map<String, TableProcessDim> configMap = new HashMap<>();

    public TableProcessFunction(MapStateDescriptor<String, TableProcessDim> mapStateDescriptor) {
        this.mapStateDescriptor = mapStateDescriptor;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 将配置信息加载到configMap中
        // 注册驱动
        Class.forName("com.mysql.cj.jdbc.Driver");
        // 建立连接
        java.sql.Connection conn = DriverManager.getConnection(Constant.MYSQL_URL, Constant.MYSQL_USER_NAME, Constant.MYSQL_PASSWORD);
        //获取数据库操作对象
        String sql = "select * from gmall2024_config.table_process_dim";
        PreparedStatement preparedStatement = conn.prepareStatement(sql);
        //执行sql
        ResultSet resultSet = preparedStatement.executeQuery();
        ResultSetMetaData metaData = preparedStatement.getMetaData();
        //处理结果集
        while (resultSet.next()) {
            // 定义一个JSON对象 用于接收遍历出来的数据
            JSONObject jsonObject = new JSONObject();
            for (int i = 1; i <= metaData.getColumnCount(); i++) {
                String columnName = metaData.getColumnName(i);
                Object columValue = resultSet.getObject(i);
                jsonObject.put(columnName, columValue);
            }
            // 将json对象转换为实体类对象
            TableProcessDim tableProcessDim = jsonObject.toJavaObject(TableProcessDim.class);
            configMap.put(tableProcessDim.getSourceTable(), tableProcessDim);
        }
        //释放资源
        resultSet.close();
        preparedStatement.close();
        conn.close();

    }

    @Override
    public void processElement(JSONObject jsonObject, BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject, TableProcessDim>>.ReadOnlyContext readOnlyContext, Collector<Tuple2<JSONObject, TableProcessDim>> collector) throws Exception {
        // 处理主流业务数据
        // 获取表明
        String table = jsonObject.getString("table");
        // 获取广播状态
        ReadOnlyBroadcastState<String, TableProcessDim> broadcastState = readOnlyContext.getBroadcastState(mapStateDescriptor);
        // 根据表名到广播状态中获取对应的配置信息
        TableProcessDim tableProcessDim = null;

        if ((tableProcessDim = broadcastState.get(table)) != null
                || (tableProcessDim = configMap.get(table)) != null) {

            // 不为空就说明获取维度数据，将维度数据往下游传递
            // 只需要将JSON中的DATA数据传递
            JSONObject dataJson = jsonObject.getJSONObject("data");
            // 对下游数据传递前对数据进行过滤
            String sinkColumns = tableProcessDim.getSinkColumns();
            deleteNotNeedColumns(dataJson, sinkColumns);
            // 补充对维度数据操作类型数据属性
            String type = jsonObject.getString("type");
            dataJson.put("type", type);
            // 将数据发送到下游算子
            collector.collect(Tuple2.of(dataJson, tableProcessDim));
        }

    }

    @Override
    public void processBroadcastElement(TableProcessDim tableProcessDim, BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject, TableProcessDim>>.Context context, Collector<Tuple2<JSONObject, TableProcessDim>> collector) throws Exception {
        // 处理广播流的业务数据,更新广播状态的数据或删除数据
        // 获取操作类型
        String op = tableProcessDim.getOp();
        // 判断
        // 获取广播状态
        BroadcastState<String, TableProcessDim> broadcastState = context.getBroadcastState(mapStateDescriptor);
        // 获取元数据表名
        String sourceTable = tableProcessDim.getSourceTable();
        if ("d".equals(op)) {
            // 从配置表删除了一条数据，要同时删除一条数据
            broadcastState.remove(sourceTable);
            configMap.remove(sourceTable);
        } else {
            // 对配置表进行读取，更新，添加，将最新的配置信息放到广播状态中
            broadcastState.put(sourceTable, tableProcessDim);
            configMap.put(sourceTable, tableProcessDim);
        }
    }
    //过滤掉不需要传递的字段
    private static void deleteNotNeedColumns(JSONObject dataJson, String sinkColumns) {
        List<String> columnlist = Arrays.asList(sinkColumns.split(","));
        Set<Map.Entry<String, Object>> entrySet = dataJson.entrySet();
        entrySet.removeIf(entry -> !columnlist.contains(entry.getKey()));
    }
}
