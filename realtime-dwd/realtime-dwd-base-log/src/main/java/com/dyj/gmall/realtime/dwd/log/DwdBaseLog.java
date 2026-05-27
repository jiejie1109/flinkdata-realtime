package com.dyj.gmall.realtime.dwd.log;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.dyj.realtime.common.base.BaseApp;
import com.dyj.realtime.common.constant.Constant;
import com.dyj.realtime.common.util.DateFormatUtil;
import com.dyj.realtime.common.util.FlinkSinkUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchemaBuilder;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SideOutputDataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.producer.ProducerConfig;

/**
 * 日志分流
 */
public class DwdBaseLog extends BaseApp {

    public static void main(String[] args) throws Exception {
        new DwdBaseLog().start(10011, 4, "dwd_dase_Log", Constant.TOPIC_LOG);
    }

    @Override
    public void handle(StreamExecutionEnvironment env, DataStreamSource<String> kafkaDs) {
        // 对流中的数据类型进行转换
        // 定义侧输出流标签
        // ETL
        OutputTag<String> dirtyTag = new OutputTag<String>("dirtyTag") {
        };
        SingleOutputStreamOperator<JSONObject> jsonObjDs = kafkaDs.process(
                new ProcessFunction<String, JSONObject>() {
                    @Override
                    public void processElement(String s, ProcessFunction<String, JSONObject>.Context context, Collector<JSONObject> out) throws Exception {
                        try {
                            JSONObject jsonObj = JSON.parseObject(s);
                            //没有发生异常，就向下游传递数据
                            out.collect(jsonObj);
                        } catch (Exception e) {
                            // 发生了异常，说明是脏数据，放入侧输出流
                            context.output(dirtyTag, s);
                        }

                    }
                }
        );
//        jsonObjDs.print("标准的JSON");
        SideOutputDataStream<String> dirtysideOutput = jsonObjDs.getSideOutput(dirtyTag);
//        dirtysideOutput.print("脏数据");

        // 讲侧输出流的脏数据写到Kafka中
        KafkaSink dirtyData = FlinkSinkUtil.getKafkaSink("dirty_data");
        dirtysideOutput.sinkTo(dirtyData);

        // 对新老访客进行标记
        // 按照设备id进行分组
        // 使用flink状态编程完成修复
        KeyedStream<JSONObject, String> keyedDS = jsonObjDs.keyBy(jsonObjD -> jsonObjD.getJSONObject("common").getString("mid"));
        SingleOutputStreamOperator<JSONObject> fixdate = keyedDS.map(
                new RichMapFunction<JSONObject, JSONObject>() {
                    private ValueState<String> lastVisitDateState;

                    @Override
                    public void open(Configuration parameters) throws Exception {
                        ValueStateDescriptor<String> valueStateDescriptor = new ValueStateDescriptor<String>("lastVisitDateState", String.class);
                        lastVisitDateState = getRuntimeContext().getState(valueStateDescriptor);
                    }

                    @Override
                    public JSONObject map(JSONObject jsonObject) throws Exception {
                        String is_new = jsonObject.getJSONObject("common").getString("is_new");
                        // 从状态获取日期
                        String lastVDate = lastVisitDateState.value();
                        Long ts = jsonObject.getLong("ts");
                        String curVisitDate = DateFormatUtil.tsToDate(ts);
                        if ("1".equals(is_new)) {
                            if (StringUtils.isEmpty(lastVDate)) {
                                // 如果键控状态为空，就将当前访问日志更新到ts当中，不对isnew进行修改
                                lastVisitDateState.update(curVisitDate);
                            } else {
                                // 如果键控状态不为空，切访问日期不是当日，则说明是老访客，将isnew设置胃0
                                if (!lastVisitDateState.equals(curVisitDate)) {
                                    is_new = "0";
                                    jsonObject.getJSONObject("common").put("is_new", is_new);
                                }
                            }

                        } else {
                            // 如果isnew标记为0，但是键控状态为null，说明是老访客首次进入程序，老访客状态丢失。
                            if (StringUtils.isEmpty(lastVDate)) {
                                String yesterDay = DateFormatUtil.tsToDate(ts - 24 * 60 * 60 * 1000);
                                lastVisitDateState.update(yesterDay);
                            }
                        }
                        return jsonObject;
                    }
                }
        );

        // 开始进行分流
        // 定义侧输出流标签
        // 错误侧输出流
        OutputTag<String> errTag = new OutputTag<String>("errTag") {
        };
        // 启动侧输出流
        OutputTag<String> startTag = new OutputTag<String>("startTag") {
        };
        // 曝光侧输出流
        OutputTag<String> dispalyTag = new OutputTag<String>("dispalyTag") {
        };
        // 动作侧输出流
        OutputTag<String> actionTag = new OutputTag<String>("actionTag") {
        };
        // 分流
        SingleOutputStreamOperator<Object> pageDS = fixdate.process(
                new ProcessFunction<JSONObject, Object>() {
                    @Override
                    public void processElement(JSONObject jsonObject, ProcessFunction<JSONObject, Object>.Context context, Collector<Object> collector) throws Exception {
                        // 处理错误日志
                        JSONObject errJsonObj = jsonObject.getJSONObject("err");
                        if (errJsonObj != null) {
                            // 将错误日志写道侧输出流
                            context.output(errTag, jsonObject.toJSONString());
                            jsonObject.remove("err");
                        }

                        JSONObject startJsonObj = jsonObject.getJSONObject("start");
                        if (startJsonObj != null) {
                            // 启动日志
                            context.output(startTag, jsonObject.toJSONString());
                        } else {
                            // 页面日志
                            JSONObject commonJsonObj = jsonObject.getJSONObject("common");
                            JSONObject pageJsonObj = jsonObject.getJSONObject("page");
                            Long ts = jsonObject.getLong("ts");
                            // 曝光日志
                            JSONArray displayArr = jsonObject.getJSONArray("displays");
                            if (displayArr != null && displayArr.size() > 0) {
                                // 遍历当前页面的所有曝光信息
                                for (int i = 0; i < displayArr.size(); i++) {
                                    // 定义一个新的JSON对象，用于封装遍历出来的数据
                                    JSONObject newDisplayJson = new JSONObject();
                                    JSONObject displayArrJSONObject = displayArr.getJSONObject(i);
                                    newDisplayJson.put("common", commonJsonObj);
                                    newDisplayJson.put("page", pageJsonObj);
                                    newDisplayJson.put("display", displayArrJSONObject);
                                    newDisplayJson.put("ts", ts);
                                    // 将曝光数据写入侧输出流
                                    context.output(dispalyTag, newDisplayJson.toJSONString());
                                }
                                jsonObject.remove("displays");
                            }
                            // 动作日志
                            JSONArray actionsArr = jsonObject.getJSONArray("actions");
                            if (actionsArr != null && actionsArr.size() > 0) {
                                // 遍历出动作
                                for (int i = 0; i < actionsArr.size(); i++) {
                                    JSONObject newActionJson = new JSONObject();
                                    JSONObject actionsArrJSONObject = actionsArr.getJSONObject(i);
                                    newActionJson.put("common", commonJsonObj);
                                    newActionJson.put("page", pageJsonObj);
                                    newActionJson.put("action", actionsArrJSONObject);
                                    //将动作日志写入侧输出流
                                    context.output(actionTag, newActionJson.toJSONString());
                                }
                                jsonObject.remove("actions");
                            }
                            // 页面日志写入主流
                            collector.collect(jsonObject.toJSONString());
                        }
                    }
                }
        );
        // 获取侧输出流
        SideOutputDataStream<String> errDS = pageDS.getSideOutput(errTag);
        SideOutputDataStream<String> startDS = pageDS.getSideOutput(startTag);
        SideOutputDataStream<String> actionDS = pageDS.getSideOutput(actionTag);
        SideOutputDataStream<String> dispalyDS = pageDS.getSideOutput(dispalyTag);
        // 返回写入到kafka不同主题中
        pageDS.sinkTo(FlinkSinkUtil.getKafkaSink(Constant.TOPIC_DWD_TRAFFIC_PAGE));
        errDS.sinkTo(FlinkSinkUtil.getKafkaSink(Constant.TOPIC_DWD_TRAFFIC_ERR));
        startDS.sinkTo(FlinkSinkUtil.getKafkaSink(Constant.TOPIC_DWD_TRAFFIC_START));
        actionDS.sinkTo(FlinkSinkUtil.getKafkaSink(Constant.TOPIC_DWD_TRAFFIC_ACTION));
        dispalyDS.sinkTo(FlinkSinkUtil.getKafkaSink(Constant.TOPIC_DWD_TRAFFIC_DISPLAY));

    }
}
