package com.dyj.gmall.realtime.dwd.app;

import com.dyj.realtime.common.constant.Constant;
import com.dyj.realtime.common.util.SQLUtil;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class DwdInteractionCommentInfo {
    public static void main(String[] args) {
        //TODO 基本环节准备
        // 流处理环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 设置并行度
        env.setParallelism(4);
        // 表执行环境
        StreamTableEnvironment tableEvn = StreamTableEnvironment.create(env);
        /* // TODO 检查点设置
        env.enableCheckpointing(5000L, CheckpointingMode.EXACTLY_ONCE);
        // 设置检查点超时时间
        env.getCheckpointConfig().setCheckpointTimeout(6000L);
        // 设置取消后，检查点是否保留
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        // 设置两个检查点之间的最小间隔时间
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(2000L);
        // 重启策略
        env.setRestartStrategy(RestartStrategies.failureRateRestart(3, Time.days(30),Time.seconds(3)));
        // 设置状态后端
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage("hdfs://hadoop102:8020/ck/");
        // 设置操作hadoop用户
        System.setProperty("HADOOP_USER_NAME", "daiyj");*/

        // 从Kafka topic_db中读取数据，创建动态表
        tableEvn.executeSql("CREATE TABLE topic_db (\n" +
                "  `database` string,\n" +
                "\t`table` string,\n" +
                "\t`type` string,\n" +
                "\t`ts` bigint,\n" +
                "\t`data` MAP<string,string>,\n" +
                "\t`old` MAP<string,string>,\n" +
                "\tproc_time as proctime()\n" +
                ") " + SQLUtil.getKafkaDDL(Constant.TOPIC_DB, Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO));

        Table comment_info = tableEvn.sqlQuery("SELECT\n" +
                "\t`data`['id'] as id,\n" +
                "\t`data`['user_id'] as user_id,\n" +
                "\t`data`['sku_id'] as sku_id,\n" +
                "\t`data`['appraise'] as appraise,\n" +
                "\t`data`['comment_txt'] as comment_txt,\n" +
                "\tts,\n" +
                "\tproc_time\n" +
                "FROM topic_db\n" +
                "where `table` = 'comment_info' and `type` = 'insert'");
        // 将表对象注册到表执行环境中
        tableEvn.createTemporaryView("comment_info", comment_info);

        // 从Hbase中读取数据
        tableEvn.executeSql("CREATE TABLE base_dic (\n" +
                " dic_code string,\n" +
                " info ROW<dic_name string>,\n" +
                " PRIMARY KEY (dic_code) NOT ENFORCED\n" +
                ") " + SQLUtil.getHBaseDDL("dim_base_dic"));

        // 使用lookupjoin 将评论表与维表进行关联
        Table join_table = tableEvn.sqlQuery("SELECT\n" +
                "\tid,\n" +
                "\tuser_id,\n" +
                "\tsku_id,\n" +
                "\tappraise,\n" +
                "\tdic_name as appraise_name,\n" +
                "\tcomment_txt,\n" +
                "\tts\n" +
                "FROM comment_info as c\n" +
                "\tJOIN base_dic FOR SYSTEM_TIME AS OF c.proc_time AS dic \n" +
                "\tON c.appraise = dic.dic_code");

        // 将关联的数据写回到kafka主题中 ->不涉及修改kafka连接器 设计修改用upsert-kafka
        tableEvn.executeSql("CREATE TABLE " + Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO + " (\n" +
                "  id string,\n" +
                "  user_id string,\n" +
                "  sku_id string,\n" +
                "  appraise string,\n" +
                "  appraise_name string,\n" +
                "  comment_txt string,\n" +
                "  ts bigint,\n" +
                "  PRIMARY KEY (id) NOT ENFORCED\n" +
                ") " + SQLUtil.getupsertKafkaDDL(Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO));
        // 写入
        join_table.executeInsert(Constant.TOPIC_DWD_INTERACTION_COMMENT_INFO);
    }
}
