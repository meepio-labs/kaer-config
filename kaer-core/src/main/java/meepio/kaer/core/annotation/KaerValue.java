package meepio.kaer.core.annotation;

import java.lang.annotation.*;

/** 将指定配置集内的一个文本键绑定到可写实例字段或单参数 void 实例方法，支持 SDK 显式绑定和 Spring Bean 自动绑定。 */
@Target({ElementType.FIELD, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface KaerValue {
    /** 区分未声明默认值与显式声明空字符串，两者在配置键被删除时有不同含义。 */
    String NO_DEFAULT = "\u0000kaer:no-default\u0000";
    /** SDK 订阅或 Spring 导入的配置集名称。 */
    String dataSetId();
    /** 该集中的字面键名，例如 order.timeout。 */
    String key();
    /** 键缺失时参与相同类型转换的备用文本；省略时首次注入缺键会失败。 */
    String defaultValue() default KaerValue.NO_DEFAULT;
}
