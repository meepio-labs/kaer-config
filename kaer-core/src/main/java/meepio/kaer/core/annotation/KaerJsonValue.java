package meepio.kaer.core.annotation;

import java.lang.annotation.*;

/** 按字段或单参数 void 实例方法的声明类型反序列化 JSON；首次注入和后续刷新使用同一解码器。 */
@Target({ElementType.FIELD, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface KaerJsonValue {
    /** JSON 原文所属的已导入配置集。 */
    String dataSetId();
    /** 保存完整 JSON 文本的配置键。 */
    String key();
    /** 键缺失时使用的 JSON 文本，也必须能转换为目标类型。 */
    String defaultValue() default KaerValue.NO_DEFAULT;
}
