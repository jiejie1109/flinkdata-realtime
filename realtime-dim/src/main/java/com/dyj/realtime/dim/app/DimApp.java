package com.dyj.realtime.dim.app;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.dyj.realtime.common.base.BaseApp;
import com.dyj.realtime.common.bean.TableProcessDim;
import com.dyj.realtime.common.constant.Constant;
import com.dyj.realtime.common.util.FlinkSourceUtil;
import com.dyj.realtime.common.util.HbaseUtil;
import com.dyj.realtime.dim.function.HbaseSinkFunction;
import com.dyj.realtime.dim.function.TableProcessFunction;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.BroadcastConnectedStream;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.Connection;
import java.util.*;

/**
 * dim的处理
 */
public class DimApp extends BaseApp {
    public static void main(String[] args) throws Exception {
        new DimApp().start(10001, 4, "dim_app", Constant.TOPIC_DB);
    }


    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> kafkaDs) {
        // 对业务数据进行简单的ETL
        SingleOutputStreamOperator<JSONObject> jsonojb = etl(kafkaDs);

        // 从flinkCDC读取配置数据的配置信息
        SingleOutputStreamOperator<TableProcessDim> tpDS = readTableProces(env);

        // tableProcessDimSingleOutputStreamOperator.print();
        // 更具配置信息做操作
        tpDS = creatHbaseTable(tpDS);

        SingleOutputStreamOperator<Tuple2<JSONObject, TableProcessDim>> dimDS = connect(tpDS, jsonojb);

        dimDS.print();
        // 同步到HBase中
        dimDS.addSink(new HbaseSinkFunction());
    }

    private static SingleOutputStreamOperator<Tuple2<JSONObject, TableProcessDim>> connect(SingleOutputStreamOperator<TableProcessDim> tpDS, SingleOutputStreamOperator<JSONObject> jsonojb) {
        // 将配置流信息进行广播
        MapStateDescriptor<String, TableProcessDim> mapStateDescriptor
                = new MapStateDescriptor<String, TableProcessDim>("mapStateDescriptor", String.class, TableProcessDim.class);
        BroadcastStream<TableProcessDim> broadcastDS = tpDS.broadcast(mapStateDescriptor);

        // 将主流业务数据和广播流数据信息进行关联
        BroadcastConnectedStream<JSONObject, TableProcessDim> connectDS = jsonojb.connect(broadcastDS);

        // 处理关联之后的方法
        SingleOutputStreamOperator<Tuple2<JSONObject, TableProcessDim>> dimDS = connectDS.process(
                new TableProcessFunction(mapStateDescriptor)
        );
        return dimDS;
    }

    private static SingleOutputStreamOperator<TableProcessDim> creatHbaseTable(SingleOutputStreamOperator<TableProcessDim> tpDS) {
        tpDS = tpDS.map(
                new RichMapFunction<TableProcessDim, TableProcessDim>() {
                    private Connection hbaseConn;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        hbaseConn = HbaseUtil.getHBaseConnection();
                    }

                    @Override
                    public void close() throws Exception {
                        HbaseUtil.closeHBaseConnection(hbaseConn);
                    }

                    @Override
                    public TableProcessDim map(TableProcessDim tableProcessDim) throws Exception {
                        // 获取操作类型
                        String op = tableProcessDim.getOp();
                        String sinkTable = tableProcessDim.getSinkTable();
                        // 获取列族
                        String[] sink = tableProcessDim.getSinkFamily().split(",");
                        if ("d".equals(op)) {
                            // 从配置表中删除了一条数据 应该从hbase对应的表删掉
                            HbaseUtil.dropHbaseTable(hbaseConn, Constant.HBASE_NAMESPACE, sinkTable);
                        } else if ("r".equals(op) || "c".equals(op)) {
                            // 从配置表中读取或添加了一条数据
                            HbaseUtil.createHBaseTable(hbaseConn, Constant.HBASE_NAMESPACE, sinkTable, sink);
                        } else {
                            // 对配置表中的数据进行了修改
                            HbaseUtil.dropHbaseTable(hbaseConn, Constant.HBASE_NAMESPACE, sinkTable);
                            HbaseUtil.createHBaseTable(hbaseConn, Constant.HBASE_NAMESPACE, sinkTable, sink);
                        }
                        return tableProcessDim;
                    }
                }
        ).setParallelism(1);
        return tpDS;
    }

    private static SingleOutputStreamOperator<TableProcessDim> readTableProces(StreamExecutionEnvironment env) {
        MySqlSource<String> sqlSource = FlinkSourceUtil.getmysqlSource("gmall2024_config", "table_process_dim");

        DataStreamSource<String> mysqlsourc = env.
                fromSource(sqlSource, WatermarkStrategy.noWatermarks(), "mysqlsourc")
                .setParallelism(1);

        // 将信息封装为pojo
        SingleOutputStreamOperator<TableProcessDim> tpDS = mysqlsourc.map(
                new MapFunction<String, TableProcessDim>() {
                    @Override
                    public TableProcessDim map(String jsonStr) throws Exception {
                        // 为了处理方便，先将json转换为json字符串
                        JSONObject jsonObject = JSON.parseObject(jsonStr);
                        // 获取op
                        String op = jsonObject.getString("op");
                        TableProcessDim tableProcessDim = null;
                        if ("d".equals(op)) {
                            // 将JSON变为pojo类型
                            tableProcessDim = jsonObject.getObject("before", TableProcessDim.class);
                        } else {
                            tableProcessDim = jsonObject.getObject("after", TableProcessDim.class);
                        }
                        tableProcessDim.setOp(op);

                        return tableProcessDim;
                    }
                }
        ).setParallelism(1);
        return tpDS;
    }

    private static SingleOutputStreamOperator<JSONObject> etl(DataStreamSource<String> kafkaDs) {
        SingleOutputStreamOperator<JSONObject> jsonojb = kafkaDs.process(
                new ProcessFunction<String, JSONObject>() {
                    @Override
                    public void processElement(String jsonStr, ProcessFunction<String, JSONObject>.Context context, Collector<JSONObject> collector) throws Exception {
                        JSONObject jsonObject = JSON.parseObject(jsonStr);
                        String db = jsonObject.getString("database");
                        String type = jsonObject.getString("type");
                        String data = jsonObject.getString("data");
                        if ("gmall2024".equals(db)
                                && ("insert".equals(type)
                                || "update".equals(type)
                                || "delete".equals(type)
                                || "bootstrap-insert".equals(type))
                                && data != null
                                && data.length() > 2) {
                            collector.collect(jsonObject);
                        }
                    }
                }
        );
        return jsonojb;
    }
}
































