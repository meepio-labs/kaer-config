// 为轻量代码编辑器提供不改变字符内容的语法着色。
// 着色只包裹原始字符，不重排或省略任何文本，避免透明输入层与着色层错位。

function escapeHtml(value) {
  return String(value).replace(/[&<>]/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' })[char])
}

function token(className, value) {
  return '<span class="tok-' + className + '">' + escapeHtml(value) + '</span>'
}

function highlightJson(value) {
  const matcher = /("(?:\\.|[^"\\])*")(\s*:)?|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|\b(?:true|false|null)\b/g
  let output = ''
  let last = 0
  let match
  while ((match = matcher.exec(value))) {
    output += escapeHtml(value.slice(last, match.index))
    const item = match[0]
    if (item.startsWith('"')) {
      // 带冒号的令牌是对象键，键名与冒号分开着色，冒号本身只转义、不重复输出。
      output += match[2] ? token('key', match[1]) + escapeHtml(match[2]) : token('string', item)
    } else if (/^-?\d/.test(item)) {
      output += token('number', item)
    } else {
      output += token('literal', item)
    }
    last = matcher.lastIndex
  }
  return output + escapeHtml(value.slice(last))
}

function highlightXmlTag(tag) {
  const head = tag.match(/^<(\/?)([^\s/>]*)/)
  if (!head) return escapeHtml(tag)
  let output = token('punct', '<') + (head[1] ? token('punct', '/') : '') + token('tag', head[2])
  let index = head[0].length
  while (index < tag.length) {
    if (tag.startsWith('/>', index)) {
      output += token('punct', '/>')
      index += 2
    } else if (tag[index] === '>') {
      output += token('punct', '>')
      index++
    } else if (/\s/.test(tag[index])) {
      let end = index
      while (end < tag.length && /\s/.test(tag[end])) end++
      output += escapeHtml(tag.slice(index, end))
      index = end
    } else if (tag[index] === '=') {
      output += token('punct', '=')
      index++
    } else if (tag[index] === '"' || tag[index] === '\'') {
      const quote = tag[index]
      let end = index + 1
      while (end < tag.length && tag[end] !== quote) end++
      end = Math.min(end + 1, tag.length)
      output += token('string', tag.slice(index, end))
      index = end
    } else {
      let end = index
      while (end < tag.length && !/[\s=/>]/.test(tag[end])) end++
      if (end === index) {
        output += escapeHtml(tag[index])
        index++
      } else {
        output += token('attr', tag.slice(index, end))
        index = end
      }
    }
  }
  return output
}

function highlightXml(value) {
  const matcher = /<!--[\s\S]*?-->|<!\[CDATA\[[\s\S]*?\]\]>|<\?[\s\S]*?\?>|<\/?[^>]+>|[^<]+/g
  let output = ''
  let last = 0
  let match
  while ((match = matcher.exec(value))) {
    output += escapeHtml(value.slice(last, match.index))
    const item = match[0]
    if (item.startsWith('<!--')) output += token('comment', item)
    else if (item.startsWith('<![CDATA[')) output += token('string', item)
    else if (item.startsWith('<?')) output += token('meta', item)
    else if (item.startsWith('<')) output += highlightXmlTag(item)
    else output += escapeHtml(item)
    last = matcher.lastIndex
  }
  return output + escapeHtml(value.slice(last))
}

function yamlCommentIndex(line) {
  let quote = null
  for (let index = 0; index < line.length; index++) {
    const char = line[index]
    if (quote) {
      if (char === quote && line[index - 1] !== '\\') quote = null
      continue
    }
    if (char === '"' || char === '\'') quote = char
    else if (char === '#' && (index === 0 || /\s/.test(line[index - 1]))) return index
  }
  return -1
}

function yamlMappingColon(text) {
  let quote = null
  for (let index = 0; index < text.length; index++) {
    const char = text[index]
    if (quote) {
      if (char === quote && text[index - 1] !== '\\') quote = null
      continue
    }
    if (char === '"' || char === '\'') quote = char
    else if (char === ':' && (index === text.length - 1 || /\s/.test(text[index + 1]))) return index
  }
  return -1
}

function highlightYamlScalars(value) {
  const matcher = /("(?:\\.|[^"\\])*"|'[^']*')|\b(?:true|false|null|~)\b|-?\d+(?:\.\d+)?\b|&[^\s]+|\*[^\s]+|![^\s]+/g
  let output = ''
  let last = 0
  let match
  while ((match = matcher.exec(value))) {
    output += escapeHtml(value.slice(last, match.index))
    const item = match[0]
    if (match[1]) output += token('string', item)
    else if (/^(?:true|false|null|~)$/.test(item)) output += token('literal', item)
    else if (/^-?\d/.test(item)) output += token('number', item)
    else output += token('meta', item)
    last = matcher.lastIndex
  }
  return output + escapeHtml(value.slice(last))
}

function highlightYamlLine(line) {
  const commentIndex = yamlCommentIndex(line)
  const code = commentIndex >= 0 ? line.slice(0, commentIndex) : line
  const comment = commentIndex >= 0 ? line.slice(commentIndex) : ''
  const colon = yamlMappingColon(code)
  let output = ''
  if (colon >= 0) {
    const prefix = code.slice(0, colon)
    const groups = prefix.match(/^(\s*)(-\s+)?(.*)$/)
    output += escapeHtml(groups[1]) + (groups[2] ? token('punct', groups[2]) : '') + token('key', groups[3]) + token('punct', ':')
    output += highlightYamlScalars(code.slice(colon + 1))
  } else {
    const groups = code.match(/^(\s*)(-\s+)?(.*)$/)
    output += escapeHtml(groups[1]) + (groups[2] ? token('punct', groups[2]) : '') + highlightYamlScalars(groups[3])
  }
  return output + (comment ? token('comment', comment) : '')
}

function highlightYaml(value) {
  return value.split('\n').map(highlightYamlLine).join('\n')
}

/** 按配置格式返回可直接绑定到 v-html 的安全着色文本。 */
export function highlightCode(value, format) {
  const source = String(value ?? '')
  if (format === 'JSON') return highlightJson(source)
  if (format === 'XML') return highlightXml(source)
  if (format === 'YAML') return highlightYaml(source)
  return escapeHtml(source)
}
