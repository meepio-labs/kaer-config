<template>
  <div class="code-editor-shell" role="group" aria-label="配置值编辑器">
    <div class="code-editor-gutter" aria-hidden="true">
      <div ref="gutter" class="code-editor-lines">
        <div v-for="line in lines" :key="line" class="code-editor-line">{{ line }}</div>
      </div>
    </div>
    <div class="code-editor-main">
      <pre ref="highlight" class="code-editor-highlight" aria-hidden="true"><code v-html="highlighted"></code></pre>
      <textarea
        :id="id"
        ref="input"
        class="code-editor-input"
        :value="modelValue"
        wrap="off"
        spellcheck="false"
        aria-label="配置值"
        @input="onInput"
        @scroll="onScroll"
        @keydown="onKeydown"
      ></textarea>
    </div>
  </div>
</template>

<script setup>
import { computed, nextTick, ref } from 'vue'
import { highlightCode } from './codeHighlight.js'

const props = defineProps({
  id: { type: String, default: undefined },
  modelValue: { type: String, default: '' },
  format: { type: String, default: 'STRING' }
})
const emit = defineEmits(['update:modelValue', 'input'])
const input = ref(null)
const highlight = ref(null)
const gutter = ref(null)

const lines = computed(() => {
  const count = Math.max(1, props.modelValue.split('\n').length)
  return Array.from({ length: count }, (_, index) => index + 1)
})
const highlighted = computed(() => highlightCode(props.modelValue, props.format))

/** 将输入层的滚动位置同步给着色层和行号层，保证文本与行号始终对齐。 */
function onScroll(event) {
  const target = event.target
  if (highlight.value) {
    highlight.value.scrollTop = target.scrollTop
    highlight.value.scrollLeft = target.scrollLeft
  }
  if (gutter.value) gutter.value.style.transform = 'translateY(' + (-target.scrollTop) + 'px)'
}

function onInput(event) {
  emit('update:modelValue', event.target.value)
  emit('input', event.target.value)
}

/** Tab 插入两个空格，保持代码缩进而无需离开编辑区。 */
function onKeydown(event) {
  if (event.key !== 'Tab' || event.shiftKey) return
  event.preventDefault()
  const target = event.target
  const start = target.selectionStart
  const end = target.selectionEnd
  const next = props.modelValue.slice(0, start) + '  ' + props.modelValue.slice(end)
  emit('update:modelValue', next)
  emit('input', next)
  nextTick(() => {
    target.selectionStart = target.selectionEnd = start + 2
  })
}
</script>
