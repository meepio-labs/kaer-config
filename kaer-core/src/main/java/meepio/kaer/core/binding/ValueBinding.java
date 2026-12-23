package meepio.kaer.core.binding;

import meepio.kaer.core.annotation.KaerValue;
import java.lang.reflect.AccessibleObject;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;

/** 一个对象成员的绑定状态，每个实例的每个成员单独记录上一次成功写入的文本。 */
public final class ValueBinding {
    /** 由接入层选择解码方式，Spring 可以使用应用自己的类型转换服务。 */
    @FunctionalInterface
    public interface Decoder {
        Object convert(String text, Type type) throws Exception;
    }

    private final AccessibleObject member;
    private final String key;
    private final String fallback;
    private final Type type;
    private final Decoder decoder;
    /** 有效文本始终非 null，以 null 表示尚未完成过写入。 */
    private String previous;

    /** 验证反射目标并保留泛型类型，初始绑定与后续刷新共用相同的转换规则。 */
    public ValueBinding(AccessibleObject member, String key, String fallback, Decoder decoder) {
        this.member = member;
        this.key = key;
        this.fallback = fallback;
        this.decoder = decoder;
        if (member instanceof Field) {
            Field field = (Field) member;
            if (Modifier.isStatic(field.getModifiers()) || Modifier.isFinal(field.getModifiers()))
                throw new IllegalArgumentException("Expected writable instance field: " + field);
            type = field.getGenericType();
        } else {
            Method method = (Method) member;
            if (Modifier.isStatic(method.getModifiers()) || method.getParameterCount() != 1 || method.getReturnType() != Void.TYPE)
                throw new IllegalArgumentException("Expected one-argument void instance method: " + method);
            type = method.getGenericParameterTypes()[0];
        }
        member.setAccessible(true);
    }

    /** 先解析再写入。仅在字段赋值或 setter 正常返回后记录文本，失败后仍可重试。 */
    public synchronized void update(Object target, String raw) throws Exception {
        if (raw == null && (fallback == null || KaerValue.NO_DEFAULT.equals(fallback)))
            throw new IllegalStateException("Missing key " + key);
        String text = raw == null ? fallback : raw;
        if (text.equals(previous)) return;
        Object value = decoder.convert(text, type);
        if (member instanceof Field) ((Field) member).set(target, value);
        else ((Method) member).invoke(target, value);
        previous = text;
    }
}
