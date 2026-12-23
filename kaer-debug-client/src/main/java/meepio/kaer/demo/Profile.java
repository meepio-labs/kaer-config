package meepio.kaer.demo;

/**
 * DebugClient 的 JSON 绑定对象，对应配置 {@code order.profile}：
 * {@code {"name":"hello world","type":"java"}}。
 * 字段名与 JSON 属性名保持一致，供 Jackson 反序列化使用。
 */
public class Profile {
    /** 配置中的名称，例如 {@code hello world}。 */
    private String name;
    /** 配置中的类型，例如 {@code java}。 */
    private String type;

    /** 返回名称。 */
    public String getName() { return name; }
    /** 设置名称，Jackson 反序列化时调用。 */
    public void setName(String name) { this.name = name; }
    /** 返回类型。 */
    public String getType() { return type; }
    /** 设置类型，Jackson 反序列化时调用。 */
    public void setType(String type) { this.type = type; }

    /** 输出便于调试观察的对象内容。 */
    @Override
    public String toString() {
        return "Profile{name='" + name + "', type='" + type + "'}";
    }
}
