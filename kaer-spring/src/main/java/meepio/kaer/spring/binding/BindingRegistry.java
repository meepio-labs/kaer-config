package meepio.kaer.spring.binding;

import meepio.kaer.core.binding.ValueBinding;
import java.lang.ref.WeakReference;
import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.core.convert.ConversionService;
import org.springframework.core.MethodParameter;
import org.springframework.core.convert.TypeDescriptor;

/** 一个 Spring 上下文共用的绑定登记表。首次创建 Bean 时登记成员，快照切换时按配置集和变更键定位需要重读的成员。 */
public final class BindingRegistry {
    private static final Log LOG = LogFactory.getLog(BindingRegistry.class);
    /** 写时复制允许刷新遍历与 Bean 注册并发；遍历期间可移除已被回收的 Bean 记录。 */
    private final List<Binding> bindings = new CopyOnWriteArrayList<>();

    /** 把属性源返回的原始文本转成成员期望的类型，可替换为 JSON 解码器。 */
    @FunctionalInterface
    interface Decoder {
        /** 解析文本并返回可写入成员的值；转换异常由初始化或刷新阶段分别处理。 */
        Object convert(String raw, TypeDescriptor type) throws Exception;
    }

    private final ConversionService conversion;

    BindingRegistry(ConversionService conversion) {
        this.conversion = conversion;
    }

    /** 使用当前应用环境的转换服务，按目标成员的 TypeDescriptor 转换普通文本。 */
    Object convertText(String raw, TypeDescriptor type) {
        return conversion.convert(raw, TypeDescriptor.valueOf(String.class), type);
    }

    /** 登记普通 @Value 字段。首次赋值交给 Spring，后续按 Environment 中实际优先级重新取值。 */
    void watchSpringField(Object bean, Field field, String dataSetId, String key, String fallback, Supplier<String> read) {
        bindings.add(new Binding(bean, field, dataSetId, key, fallback, read, this::convertText));
    }

    /** 登记 Kaer 专属字段或方法并立即注入。同一绑定上的加锁使首次赋值与动态刷新串行。 */
    void bindKaerMember(Object bean, AccessibleObject member, String dataSetId, String key, String fallback,
                        Supplier<String> read, Decoder decode) {
        Binding binding = new Binding(bean, member, dataSetId, key, fallback, read, decode);
        synchronized (binding) {
            bindings.add(binding);
            try {
                binding.update(bean);
            } catch (Exception e) {
                // 初次转换或写入失败时撤销登记，使 Bean 初始化携带配置集和键名报错。
                bindings.remove(binding);
                throw new IllegalStateException("Cannot initialize Kaer binding " + dataSetId + "/" + key, e);
            }
        }
    }

    /** 只更新命中变更键的绑定。专属注解额外匹配 dataSetId；单个绑定失败记日志，继续处理其他成员。 */
    public void refresh(String dataSetId, Set<String> keys) {
        IllegalStateException error = null;
        for (Binding binding : bindings) {
            // 暂取强引用保证本轮写入期间 Bean 存活；已经回收的 Bean 在此清理。
            Object bean = binding.bean.get();
            if (bean == null) { bindings.remove(binding); continue; }
            if ((!keys.contains(binding.key) && !binding.failed) || (binding.dataSetId != null && !dataSetId.equals(binding.dataSetId))) continue;
            try { binding.update(bean); }
            catch (Exception e) {
                error = new IllegalStateException("Cannot refresh " + dataSetId + "/" + binding.key, e);
                LOG.warn(error.getMessage());
            }
        }
        if (error != null) throw error;
    }

    /** 一个 Bean 成员的读取、解码和写入规则，并记录上次成功写入的原文。 */
    private static final class Binding {
        /** 对业务对象仅持弱引用，避免登记表单独延长 Bean 生命周期。 */
        final WeakReference<Object> bean;
        /** 反射写入目标，可以是实例字段或单参数实例方法。 */
        final AccessibleObject member;
        /** dataSetId 为空表示普通 Spring 键，仅按 key 过滤；限定名和专属注解同时匹配数据集。 */
        final String dataSetId, key;
        /** 每次调用都读取此时有效的文本，反映最新快照与当前属性源优先级。 */
        final Supplier<String> read;
        /** 与纯 Java SDK 共用目标类型检查、默认值处理及写入成功后的文本去重。 */
        final ValueBinding value;
        volatile boolean failed;

        Binding(Object bean, AccessibleObject member, String dataSetId, String key, String fallback, Supplier<String> read, Decoder decoder) {
            this.bean = new WeakReference<>(bean);
            this.member = member;
            this.dataSetId = dataSetId;
            this.key = key;
            this.read = read;
            TypeDescriptor descriptor = member instanceof Field ? new TypeDescriptor((Field) member)
                    : new TypeDescriptor(new MethodParameter((Method) member, 0));
            this.value = new ValueBinding(member, key, fallback, (text, type) -> decoder.convert(text, descriptor));
        }

        /** 串行读取最新属性并写入成员，防止首次登记与并发刷新倒序覆盖。 */
        synchronized void update(Object target) throws Exception {
            try {
                value.update(target, read.get());
                failed = false;
            } catch (Exception e) {
                failed = true;
                throw e;
            }
        }
    }
}
