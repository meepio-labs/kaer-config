package meepio.kaer.client;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Type;

/** Java SDK 与 Spring JSON 注入共用的文本编解码入口。 */
public final class KaerJson {
    /** 复用编解码器，并拒绝合法 JSON 文档后附加的多余标记。 */
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    /** 纯 Java 的普通值绑定按标量文本转换，String 保留原文；结构化文本由 JSON 注解解析。 */
    static Object convertText(String text, Type type) {
        return JSON.convertValue(text, JSON.constructType(type));
    }

    private KaerJson() {}

    /** 将业务对象序列化为可存入配置字段的 JSON 文本。 */
    public static String write(Object value) throws JsonProcessingException { return JSON.writeValueAsString(value); }
    /** 按具体类读取 JSON，适用于普通对象和标量。 */
    public static <T> T read(String text, Class<T> type) throws JsonProcessingException { return JSON.readValue(text, type); }
    /** 通过类型引用保留集合元素等泛型信息。 */
    public static <T> T read(String text, TypeReference<T> type) throws JsonProcessingException { return JSON.readValue(text, type); }
    /** 按反射得到的声明类型解析，用于注解字段或方法参数的泛型绑定。 */
    public static Object read(String text, Type type) throws JsonProcessingException {
        return JSON.readValue(text, JSON.constructType(type));
    }
}
