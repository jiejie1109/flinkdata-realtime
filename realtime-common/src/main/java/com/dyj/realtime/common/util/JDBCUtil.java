package com.dyj.realtime.common.util;

import com.dyj.realtime.common.constant.Constant;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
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

    public static <T> List<T> queryList(Connection conn, String sql, Class<T> clz, boolean... isUnderLineToCamel) {
        boolean defaultIsUToC = false;
        if (isUnderLineToCamel.length > 0) {
            defaultIsUToC = isUnderLineToCamel[0];
        }

        // 注册驱动
        return null;
    }
}
