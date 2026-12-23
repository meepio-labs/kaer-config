package meepio.kaer.server.draft;

import meepio.kaer.server.release.ReleaseCommand;
import meepio.kaer.server.support.RequestValidation;

import com.fasterxml.jackson.databind.*;
import meepio.kaer.storage.model.SnapshotRow;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.*;
import javax.xml.parsers.DocumentBuilderFactory;
import org.xml.sax.InputSource;
import org.xml.sax.helpers.DefaultHandler;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.constructor.SafeConstructor;

/** 单个配置字段的编辑表示。格式决定语法校验和控制台回显，正文始终以文本分发。 */
public class ConfigField {
    /** 前后端共同支持的四种编辑格式。 */
    public enum Format { STRING, JSON, XML, YAML }
    /** key 为配置键，value 为原文，包含 JSON、XML 或 YAML 的完整文本。 */
    public String key, value;
    /** 未指定格式的字段视作普通字符串。 */
    public Format format = Format.STRING;
    /** 整份快照的字节数上限，编码时也用于提前拒绝明显超限的文本。 */
    private static final int MAX = 1024 * 1024;
    /** 严格读取一个 JSON 值，拒绝尾随多余内容。 */
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /** 按所选格式试解析字段。XML 禁用 DOCTYPE，YAML 使用安全构造器并限制集合别名。 */
    private void validate() {
        RequestValidation.check(key != null && !key.isEmpty() && format != null && value != null, "key, format and text required");
        try {
            switch (format) {
                case JSON:
                    JsonNode node = JSON.readTree(value);
                    if (node == null || node.isMissingNode()) throw new IllegalArgumentException();
                    break;
                case XML:
                    DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
                    factory.setNamespaceAware(true);
                    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                    javax.xml.parsers.DocumentBuilder parser = factory.newDocumentBuilder();
                    parser.setErrorHandler(new DefaultHandler());
                    parser.parse(new InputSource(new StringReader(value)));
                    break;
                case YAML:
                    LoaderOptions options = new LoaderOptions();
                    options.setMaxAliasesForCollections(32);
                    new Yaml(new SafeConstructor(options)).load(value);
                    break;
                default: break;
            }
        } catch (Exception invalid) {
            RequestValidation.check(false, "Invalid " + format + " for key " + key);
        }
    }

    /** 校验原始文本或结构化字段，写成 UTF-8 Properties。字段格式单独存放，以便以后按原类型回显。 */
    public static SnapshotRow encode(ReleaseCommand command, ObjectMapper mapper) throws Exception {
        SnapshotRow row = new SnapshotRow();
        RequestValidation.check((command.content == null) != (command.fields == null), "provide content or fields");
        String text = command.content;
        if (command.fields != null) {
            // 记录每个键的编辑格式，同时利用 put 的返回值检测重复键。
            Map<String,String> formats = new TreeMap<>();
            StringBuilder body = new StringBuilder();
            for (ConfigField field : command.fields) {
                RequestValidation.check(field != null && field.value != null && field.key != null
                        && (long) body.length() + field.key.length() + field.value.length() <= MAX, "invalid or oversized field");
                field.validate();
                RequestValidation.check(formats.put(field.key, field.format.name()) == null, "duplicate key " + field.key);
                escape(body, field.key);
                body.append('=');
                escape(body, field.value);
                body.append('\n');
            }
            text = body.toString();
            row.formats = mapper.writeValueAsString(formats);
        }
        row.content = text.getBytes(StandardCharsets.UTF_8);
        RequestValidation.check(row.content.length <= MAX, "maximum snapshot size is 1 MiB");
        if (command.fields == null) {
            try { new Properties().load(new StringReader(text)); }
            catch (IllegalArgumentException e) { RequestValidation.check(false, "invalid Properties text"); }
        }
        return row;
    }

    /** 按 Properties 规则转义换行、空格和键值分隔符，使解析可以还原原文。 */
    private static void escape(StringBuilder out, String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '\n': out.append("\\n"); break;
                case '\r': out.append("\\r"); break;
                case '\t': out.append("\\t"); break;
                case '\f': out.append("\\f"); break;
                case '\\': case '=': case ':': case '#': case '!': case ' ': out.append('\\');
                default: out.append(c);
            }
        }
    }

    /** 解析快照并按键排序；旧快照缺少格式元数据时使用 STRING。 */
    public static List<ConfigField> decode(SnapshotRow row) throws Exception {
        Properties values = new Properties();
        values.load(new StringReader(new String(row.content, StandardCharsets.UTF_8)));
        JsonNode formats = row.formats == null ? JSON.createObjectNode() : JSON.readTree(row.formats);
        List<ConfigField> fields = new ArrayList<>();
        for (String key : new TreeSet<>(values.stringPropertyNames())) {
            ConfigField field = new ConfigField();
            field.key = key;
            field.value = values.getProperty(key);
            field.format = Format.valueOf(formats.path(key).asText("STRING"));
            fields.add(field);
        }
        return fields;
    }
}
