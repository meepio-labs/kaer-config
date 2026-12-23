import { parseDocument } from 'yaml'

export const formats = ['STRING', 'JSON', 'XML', 'YAML']

/** 将服务端格式枚举转换为页面展示文案。 */
export function formatLabel(format) {
  return format === 'STRING' ? '无' : format
}

/** 解析并返回 XML 文档，拒绝空文档、错误语法和 DOCTYPE。 */
function parseXml(value) {
  const doc = new DOMParser().parseFromString(value, 'application/xml')
  if (doc.querySelector('parsererror')) throw Error('请输入完整 XML')
  if (doc.doctype) throw Error('请输入完整 XML，并移除 DOCTYPE')
  return doc
}

function meaningfulChildren(node) {
  return Array.from(node.childNodes).filter(child =>
    child.nodeType !== 3 || child.nodeValue.trim())
}

/** 递归格式化 XML 节点；混合文本和子元素的内容保持单行，避免破坏原文空白语义。 */
function formatXmlNode(node, depth) {
  const indent = '  '.repeat(depth)
  const serializer = new XMLSerializer()
  if (node.nodeType === 3) {
    const text = serializer.serializeToString(node).trim()
    return text ? [indent + text] : []
  }
  if (node.nodeType === 4) return [indent + '<![CDATA[' + node.nodeValue + ']]>']
  if (node.nodeType === 7) return [indent + '<?' + node.target + (node.data ? ' ' + node.data : '') + '?>']
  if (node.nodeType === 8) return [indent + '<!--' + node.nodeValue + '-->']
  if (node.nodeType !== 1) return []

  const children = meaningfulChildren(node)
  const serializerNode = serializer.serializeToString(node.cloneNode(false))
  if (!children.length) return [indent + serializerNode]

  const open = serializerNode.replace(/\s*\/>$/, '>')
  const hasElement = children.some(child => child.nodeType === 1)
  const hasText = children.some(child => child.nodeType === 3 || child.nodeType === 4)
  if (hasElement && hasText) return [indent + serializer.serializeToString(node)]
  if (!hasElement) {
    const content = children.map(child => formatXmlNode(child, depth + 1).join('\n').trim()).join(' ')
    return [indent + open + content + '</' + node.nodeName + '>']
  }

  const lines = [indent + open]
  for (const child of children) lines.push(...formatXmlNode(child, depth + 1))
  lines.push(indent + '</' + node.nodeName + '>')
  return lines
}

function formatXml(value) {
  const doc = parseXml(value)
  const lines = []
  for (const child of doc.childNodes) lines.push(...formatXmlNode(child, 0))
  return lines.join('\n')
}

/** 校验单个配置值的格式；STRING 不限制内容，其余格式与保存校验保持一致。 */
export function formatError({ format, value }) {
  try {
    if (format === 'JSON') JSON.parse(value)
    if (format === 'YAML') {
      const doc = parseDocument(value, { schema: 'core' })
      if (doc.errors.length || doc.warnings.length) throw (doc.errors[0] || doc.warnings[0])
    }
    if (format === 'XML') parseXml(value)
    return ''
  } catch (error) { return format + ' 格式错误 · ' + error.message }
}

/** 格式化配置值；YAML 保留注释，JSON/XML 使用两空格缩进。 */
export function formatValue({ format, value }) {
  if (format === 'STRING') return value
  if (format === 'JSON') return JSON.stringify(JSON.parse(value), null, 2)
  if (format === 'YAML') {
    const doc = parseDocument(value, { schema: 'core' })
    if (doc.errors.length || doc.warnings.length) throw (doc.errors[0] || doc.warnings[0])
    return doc.toString({ indent: 2, lineWidth: 0 }).replace(/\n+$/, '')
  }
  if (format === 'XML') return formatXml(value)
  return value
}

export function validateFields(fields) {
  const keys = new Set()
  return fields.map(({ key, format, value }) => {
    if (!key.trim() || keys.has(key)) throw Error('配置键为空或重复：' + key)
    keys.add(key)
    const error = formatError({ format, value })
    if (error) throw Error(key + ' · ' + error)
    return { key, format, value }
  })
}
