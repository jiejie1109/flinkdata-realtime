package com.dyj.realtime.common.util;

import com.dyj.realtime.common.constant.Constant;

public class SQLUtil {
    // 获取Kafka连接器属性
    public static String getKafkaDDL(String topic, String groupId) {
        return "WITH (\n" +
                " 'connector' = 'kafka',\n" +
                " 'topic' = '" + topic + "',\n" +
                " 'properties.bootstrap.servers' = 'hadoop102:9092',\n" +
                " 'properties.group.id' = '" + groupId + "',\n" +
                " 'scan.startup.mode' = 'latest-offset',\n" +
                " 'format' = 'json'\n" +
                ")";
    }

    // 获取Hbase连接属性
    public static String getHBaseDDL(String table_name) {
        return "WITH (\n" +
                " 'connector' = 'hbase-2.2',\n" +
                " 'table-name' = '" + Constant.HBASE_NAMESPACE + ":" + table_name + "',\n" +
                " 'zookeeper.quorum' = 'hadoop102,hadoop103,hadoop104:2181',\n" +
                " 'lookup.async' = 'true',\n" +
                " 'lookup.cache' = 'PARTIAL',\n" +
                " 'lookup.partial-cache.max-rows' = '500',\n" +
                " 'lookup.partial-cache.expire-after-access' = '1 hour',\n" +
                " 'lookup.partial-cache.expire-after-write' = '1 hour' \n" +
                ")";
    }

    // 获取upsert连接器的连接属性
    public static String getupsertKafkaDDL(String topic) {
        return "WITH (\n" +
                "  'connector' = 'upsert-kafka',\n" +
                "  'topic' = '" + topic + "',\n" +
                "  'properties.bootstrap.servers' = '" + Constant.KAFKA_BROKERS + "',\n" +
                "  'key.format' = 'json',\n" +
                "  'value.format' = 'json'\n" +
                ")";
    }
}
