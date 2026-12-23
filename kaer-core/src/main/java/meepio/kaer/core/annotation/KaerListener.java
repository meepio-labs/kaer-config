package meepio.kaer.core.annotation;

import java.lang.annotation.*;

/** 监听已订阅配置集的运行期快照差异。业务方法可无参数，也可接收一个 KaerConfigChangedEvent。 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface KaerListener {
    /** 必填的数据集标识，必须与本应用导入或订阅的标识一致。 */
    String dataSetId();
    /** 空数组表示监听整集；指定多个键时，任意一个命中便调用一次业务方法。 */
    String[] keys() default {};
}
