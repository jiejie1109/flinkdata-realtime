package com.dyj.realtime.common.util;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;

public class HbaseUtil {
    // 获取连接
    public static Connection getHBaseConnection() throws IOException {
        //连接对象
        Configuration conf = new Configuration();
        conf.set("hbase.zookeeper.quorum", "hadoop102,hadoop103,hadoop104");
        conf.set("hbase.zookeeper.property.clientPort", "2181");
        Connection hbconnection = ConnectionFactory.createConnection(conf);
        return hbconnection;
    }

    // 关闭连接
    public static void closeHBaseConnection(Connection hbconnection) throws IOException {
        if (hbconnection != null && !hbconnection.isClosed()) {
            hbconnection.close();
        }
    }

    // 删除表
    public static void dropHbaseTable(Connection hbconnection, String namespace, String tableName) {
        // 判断一下删除的表是否存在
        try (Admin admin = hbconnection.getAdmin()) {
            TableName tableNameObj = TableName.valueOf(namespace, tableName);
            if (!admin.tableExists(tableNameObj)) {
                System.out.println("要删除的表不存在");
                return;
            }
            admin.disableTable(tableNameObj);
            admin.deleteTable(tableNameObj);
            System.out.println("表已经删除了");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    // 建表
    public static void createHBaseTable(Connection hbconnection, String namespace, String tableName, String... families) {
        if (families.length < 1) {
            System.out.println("请提供列族");
            return;
        }
        try (Admin admin = hbconnection.getAdmin()) {
            TableName tableNameObj = TableName.valueOf(namespace, tableName);
            if (admin.tableExists(tableNameObj)) {
                System.out.println("表已经存在");
                return;
            }
            TableDescriptorBuilder tableDescriptorBuilder = TableDescriptorBuilder.newBuilder(tableNameObj);
            for (String family : families) {
                ColumnFamilyDescriptor columnFamilyDescriptor = ColumnFamilyDescriptorBuilder.newBuilder(Bytes.toBytes(family)).build();
                tableDescriptorBuilder.setColumnFamily(columnFamilyDescriptor);
            }
            admin.createTable(tableDescriptorBuilder.build());
            System.out.println("表已经创建成功");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
