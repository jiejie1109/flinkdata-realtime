package com.dyj.realtime.common.util;

import com.alibaba.fastjson.JSONObject;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.util.Bytes;

import java.io.IOException;
import java.util.Set;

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

    // put数据

    /**
     *
     * @param hbaseConn 连接对象
     * @param namespace 命名空间
     * @param tableName 表名
     * @param rowKey    rowKey
     * @param family    列族
     * @param jsonObj   传入的json数据
     */
    public static void putRow(Connection hbaseConn, String namespace, String tableName, String rowKey, String family, JSONObject jsonObj) {
        TableName tableNameObj = TableName.valueOf(namespace, tableName);
        try (Table table = hbaseConn.getTable(tableNameObj)) {
            Put put = new Put(Bytes.toBytes(rowKey));
            // 获取到所有的key
            Set<String> columns = jsonObj.keySet();
            for (String column : columns) {
                String value = jsonObj.getString(column);
                if (StringUtils.isNotEmpty(value)) {
                    put.addColumn(Bytes.toBytes(family), Bytes.toBytes(column), Bytes.toBytes(value));
                }
            }
            table.put(put);
            System.out.println("数据已经插入");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static void delRow(Connection hbaseConn, String namespace, String tableName, String rowKey) {
        TableName tableNameObj = TableName.valueOf(namespace, tableName);
        try (Table table = hbaseConn.getTable(tableNameObj)) {
            Delete delete = new Delete(Bytes.toBytes(rowKey));
            table.delete(delete);
            System.out.println("表已经删除成功");
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}













































