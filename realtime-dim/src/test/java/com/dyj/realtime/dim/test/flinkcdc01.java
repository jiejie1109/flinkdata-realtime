package com.dyj.realtime.dim.test;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.StreamCorruptedException;

public class flinkcdc01 {
    public static void main(String[] args) {
        // 准备环
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 设置并行度
        env.setParallelism(1);
        // 读取mysql

    }
}
