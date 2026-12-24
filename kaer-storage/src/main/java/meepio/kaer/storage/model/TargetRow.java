package meepio.kaer.storage.model;

/** 数据库根据当前计划和实例桶选择出的通知目标。 */
public class TargetRow {
    /** 选出目标时的发布计划修订，供流内去重及客户端比较。 */
    public long revision;
    public long generation;
    /** 该实例应装入的内容版本，取稳定版或候选版。 */
    public long version;
    /** 该内容版本原始字节的 SHA-256 十六进制摘要。 */
    public String digest;
    /** 当前目标是否代表配置集撤销；撤销时版本和摘要均为空。 */
    public boolean revoked;
}
