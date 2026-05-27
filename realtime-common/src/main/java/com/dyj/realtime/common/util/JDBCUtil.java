package com.dyj.realtime.common.util;

import com.dyj.realtime.common.constant.Constant;
import com.google.common.base.CaseFormat;
import org.apache.commons.beanutils.BeanUtils;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

/**
 * 通过JDBC操作Mysql
 */
public class JDBCUtil {


    public static Connection getmysqlconn() throws Exception {
        // 获取Mysql连接
        Class.forName("com.mysql.cj.jdbc.Driver");
        // 建立连接
        java.sql.Connection conn = DriverManager.getConnection(Constant.MYSQL_URL, Constant.MYSQL_USER_NAME, Constant.MYSQL_PASSWORD);
        return conn;
    }

    // 关闭Mysql连接
    public static void closedConntion(Connection conn) throws SQLException {
        if (conn != null && !conn.isClosed()) {
            conn.close();
        }
    }

    public static <T> List<T> queryList(Connection conn, String sql, Class<T> clz, boolean... isUnderLineToCamel) throws Exception {
        List<T> resList = new ArrayList<T>();
        boolean defaultIsUToC = false;
        if (isUnderLineToCamel.length > 0) {
            defaultIsUToC = isUnderLineToCamel[0];
        }
        // 注册驱动
        PreparedStatement preparedStatement = conn.prepareStatement(sql);
        ResultSet rs = preparedStatement.executeQuery();
        ResultSetMetaData metaData = rs.getMetaData();
        while (rs.next()) {
            T obj = clz.getDeclaredConstructor().newInstance();
            for (int i = 0; i<=metaData.getColumnCount();i++){
                String columnName = metaData.getColumnName(i);
                Object columnValue = rs.getObject(i);
                if(defaultIsUToC){
                    columnName = CaseFormat.UPPER_UNDERSCORE.to(CaseFormat.LOWER_CAMEL,columnName);
                }
                BeanUtils.setProperty(obj,columnName,columnValue);
            }
            resList.add(obj);
        }

        return resList;
    }
}
