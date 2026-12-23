package meepio.kaer.storage.model;

/** 单一历史版本的全部内容与管理端回显所需的格式元数据。 */
public class SnapshotRow {
    /** 键到编辑格式的 JSON 映射，原始文本方式发布或旧数据可为空。 */
    public String formats;
    /** UTF-8 Properties 原始字节，计算快照摘要和网络分发时使用同一内容。 */
    public byte[] content;
}
