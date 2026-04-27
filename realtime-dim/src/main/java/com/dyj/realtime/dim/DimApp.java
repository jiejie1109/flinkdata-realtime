package com.dyj.realtime.dim;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.dyj.realtime.common.bean.TableProcessDim;
import com.dyj.realtime.common.constant.Constant;
import com.dyj.realtime.common.util.HbaseUtil;
import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import com.ververica.cdc.connectors.mysql.table.StartupOptions;
import com.ververica.cdc.debezium.JsonDebeziumDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.BroadcastConnectedStream;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.hadoop.hbase.client.Connection;

import java.io.IOException;
import java.util.Properties;

/**
 * dim的处理
 */
public class DimApp {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 设置并行度
        env.setParallelism(4);
        // 检查点相关设置
        env.enableCheckpointing(5000L, CheckpointingMode.EXACTLY_ONCE);
        // 设置检查点超时时间
        env.getCheckpointConfig().setCheckpointTimeout(60000L);
        // 设置job取消后检查点时候保留
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        // 设置两个检查点最小间隔时间
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(2000L);
        // 设置重启策略
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(3, 3000L));
        env.setRestartStrategy(RestartStrategies.failureRateRestart(3, Time.days(30), Time.seconds(3)));
        // 设置检查点存储路径以及状态后端
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage("hdfs://hadoop102:8020/ck");

        // 操作hadoop用户
        System.setProperty("HADOOP_USER_NAME", "daiyj");


        // 从kafka读取数据
        // 声明消费者主题和消费者组
        String groupId = "dim_app_group";
        // 创造消费者对象
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(Constant.KAFKA_BROKERS)
                .setTopics(Constant.TOPIC_DB)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                // 如果使用flink的SimpleStringSchema 处理字符串的消息进行反序列化，不能处理空字符串
                // .setValueOnlyDeserializer(new SimpleStringSchema())
                .setValueOnlyDeserializer(
                        new DeserializationSchema<String>() {
                            @Override
                            public String deserialize(byte[] bytes) throws IOException {
                                if (bytes != null) {
                                    return new String(bytes);
                                }
                                return null;
                            }

                            @Override
                            public boolean isEndOfStream(String s) {
                                return false;
                            }

                            @Override
                            public TypeInformation<String> getProducedType() {
                                return TypeInformation.of(String.class);
                            }
                        }
                )
                .build();
        // 封装为流
        DataStreamSource<String> Kafka_DS = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka_Source");

        // 对业务数据进行简单的ETL
        SingleOutputStreamOperator<JSONObject> jsonojb = Kafka_DS.process(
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

        // jsonojb.print();
        // 从flinkCDC读取配置数据的配置信息
        Properties properties = new Properties();
        properties.setProperty("useSSL", "false");
        properties.setProperty("allowPublicKeyRetrieval", "true");

        MySqlSource<String> sqlSource = MySqlSource.<String>builder()
                .hostname(Constant.MYSQL_HOST)
                .port(Constant.MYSQL_PORT)
                .databaseList("gmall2024_config")
                .tableList("gmall2024_config.table_process_dim")
                .username(Constant.MYSQL_USER_NAME)
                .password(Constant.MYSQL_PASSWORD)
                .deserializer(new JsonDebeziumDeserializationSchema())
                .startupOptions(StartupOptions.initial())
                .jdbcProperties(properties)
                .build();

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

        // tableProcessDimSingleOutputStreamOperator.print();
        // 更具配置信息做操作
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

        // 将配置流信息进行广播
        MapStateDescriptor<String, TableProcessDim> mapStateDescriptor
                = new MapStateDescriptor<String, TableProcessDim>("mapStateDescriptor", String.class, TableProcessDim.class);
        BroadcastStream<TableProcessDim> broadcastDS = tpDS.broadcast(mapStateDescriptor);

        // 将主流业务数据和广播流数据信息进行关联
        BroadcastConnectedStream<JSONObject, TableProcessDim> connectDS = jsonojb.connect(broadcastDS);

        // 处理关联之后的方法
        SingleOutputStreamOperator<Tuple2<JSONObject,TableProcessDim>> dimDS = connectDS.process(new BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject,TableProcessDim>>() {
            @Override
            public void processElement(JSONObject jsonObject, BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject,TableProcessDim>>.ReadOnlyContext readOnlyContext, Collector<Tuple2<JSONObject,TableProcessDim>> collector) throws Exception {
                // 处理主流业务数据
                // 获取表明
                String table = jsonObject.getString("table");
                // 获取广播状态
                ReadOnlyBroadcastState<String, TableProcessDim> broadcastState = readOnlyContext.getBroadcastState(mapStateDescriptor);
                // 根据表名到广播状态中获取对应的配置信息
                TableProcessDim tableProcessDim = broadcastState.get(table);
                if (tableProcessDim != null) {
                    // 不为空就说明获取维度数据，将维度数据往下游传递
                    // 补充对维度数据操作类型数据属性
                    String type = jsonObject.getString("type");
                    // 只需要将JSON中的DATA数据传递
                    JSONObject dataJson = jsonObject.getJSONObject("data");
                    dataJson.put("type",type);
                    // 将数据发送到下游算子
                    collector.collect(Tuple2.of(dataJson,tableProcessDim));
                }

            }

            @Override
            public void processBroadcastElement(TableProcessDim tableProcessDim, BroadcastProcessFunction<JSONObject, TableProcessDim, Tuple2<JSONObject,TableProcessDim>>.Context context, Collector<Tuple2<JSONObject,TableProcessDim>> collector) throws Exception {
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
                } else {
                    // 对配置表进行读取，更新，添加，将最新的配置信息放到广播状态中
                    broadcastState.put(sourceTable, tableProcessDim);
                }

            }
        });

        dimDS.print();

        env.execute();
    }
}
































