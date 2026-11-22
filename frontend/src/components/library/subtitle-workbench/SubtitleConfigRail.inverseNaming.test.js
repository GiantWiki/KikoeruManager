import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { reactive } from 'vue'
import { describe, expect, it, vi } from 'vitest'
import { mount } from '@vue/test-utils'

import SubtitleConfigRail from './SubtitleConfigRail.vue'

function makeCtx(namingStrategy) {
  const ctx = reactive({
    subtitleOptions: reactive({
      namingStrategy,
      subtitleFilterRules: [],
      aiMatchMode: 'rule_ai_auto',
      aiConfidenceThreshold: 85,
    }),
    pairingAudioSelectedCount: 0,
    pairingSubtitleSelectedCount: 0,
    pairingPairCount: 0,
    treeSelectedCount: 0,
    treeVisibleCount: 0,
    treeSearchText: '',
    canClearSequenceSelection: false,
    canClearManualPairs: false,
    canOpenSubtitleInspectorFilterDeleteDialog: false,
    setSubtitleOption: vi.fn((key, value) => {
      ctx.subtitleOptions[key] = value
    }),
    clearSubtitleSequenceSelection: vi.fn(),
    clearSubtitleManualPairs: vi.fn(),
    openSubtitleInspectorFilterDeleteDialog: vi.fn(),
    addSubtitleFilterRule: vi.fn(),
    removeActiveSubtitleFilterRule: vi.fn(),
  })
  return ctx
}

function mountRail(ctx, mode) {
  return mount(SubtitleConfigRail, {
    props: { ctx, mode: mode || 'pairing' },
    global: { stubs: { AppDropdown: { template: '<div><slot /></div>' } } },
  })
}

function findInverseToggle(wrapper) {
  return wrapper.findAll('[role="switch"]').find(t => t.attributes('aria-label') === '反命名')
}

describe('SubtitleConfigRail 反命名 toggle（pairing 模式）', () => {
  it('pairing 分支渲染出反命名 toggle，且初始态为关闭（默认 audio）', () => {
    const ctx = makeCtx('audio')
    const wrapper = mountRail(ctx)

    const toggle = findInverseToggle(wrapper)
    expect(toggle, 'pairing 分支必须渲染 aria-label=反命名 的 switch').toBeTruthy()
    expect(toggle.classes()).toContain('subtitle-switch')
    expect(toggle.attributes('aria-checked')).toBe('false')
    expect(toggle.attributes('title')).toContain('反命名已关闭')
    expect(wrapper.text()).toContain('开 = 音频跟随字幕名；关 = 字幕跟随音频名')
    expect(wrapper.text()).toContain('字幕改名为音频名（默认）')
    expect(ctx.setSubtitleOption).not.toHaveBeenCalled()
  })

  it('开启后 namingStrategy 变为 subtitle，再次点击回 audio，UI 随状态更新', async () => {
    const ctx = makeCtx('audio')
    const wrapper = mountRail(ctx)
    const toggle = findInverseToggle(wrapper)

    await toggle.trigger('click')
    expect(ctx.setSubtitleOption).toHaveBeenCalledWith('namingStrategy', 'subtitle')
    expect(ctx.subtitleOptions.namingStrategy).toBe('subtitle')
    expect(findInverseToggle(wrapper).attributes('aria-checked')).toBe('true')
    expect(wrapper.text()).toContain('音频改名为字幕名')
    expect(findInverseToggle(wrapper).attributes('title')).toContain('反命名已开启')

    await findInverseToggle(wrapper).trigger('click')
    expect(ctx.setSubtitleOption).toHaveBeenLastCalledWith('namingStrategy', 'audio')
    expect(ctx.subtitleOptions.namingStrategy).toBe('audio')
    expect(findInverseToggle(wrapper).attributes('aria-checked')).toBe('false')
    expect(wrapper.text()).toContain('字幕改名为音频名（默认）')
  })

  it('可证伪：初始 namingStrategy=subtitle 时 toggle 必须为开启态（状态由 ctx 派生，非硬编码）', () => {
    const ctx = makeCtx('subtitle')
    const wrapper = mountRail(ctx)
    const toggle = findInverseToggle(wrapper)

    expect(toggle.attributes('aria-checked')).toBe('true')
    expect(toggle.classes()).toContain('checked')
    expect(wrapper.text()).toContain('音频改名为字幕名')
    expect(ctx.setSubtitleOption).not.toHaveBeenCalled()
  })

  it('非 pairing 模式不渲染反命名 toggle（渲染分支限定）', () => {
    const wrapper = mountRail(makeCtx('audio'), 'settings')
    expect(findInverseToggle(wrapper)).toBeFalsy()
  })
})

describe('两条配对路径的 ctx 透传（宿主接线，源码结构断言）', () => {
  const files = {
    subtitleImport: resolve(process.cwd(), 'src/components/subtitle-import/SubtitleImportWorkbench.vue'),
    library: resolve(process.cwd(), 'src/views/Library.vue'),
    stage: resolve(process.cwd(), 'src/components/library/subtitle-workbench/SubtitleWorkbenchStage.vue'),
  }

  function read(path) {
    return readFileSync(path, 'utf8')
  }

  function sliceComputedCtx(source, constName) {
    const start = source.indexOf('const ' + constName + ' = computed(() => ({')
    if (start < 0) return ''
    const end = source.indexOf('}))', start)
    return source.slice(start, end < 0 ? source.length : end + 3)
  }
  it.each([
    ['SubtitleImportWorkbench.vue (/subtitle-import)', 'subtitleImport'],
    ['Library.vue (内嵌)', 'library'],
  ])('%s 的 subtitleConfigCtx 暴露 subtitleOptions 与 setSubtitleOption 并作为 configCtx 传入 stage', (_label, fileKey) => {
    const path = files[fileKey]
    const source = read(path)
    const ctxBlock = sliceComputedCtx(source, 'subtitleConfigCtx')
    expect(ctxBlock, path + ' 必须定义 subtitleConfigCtx').not.toBe('')
    expect(ctxBlock).toMatch(/subtitleOptions:\s*subtitleOptions\.value/)
    expect(ctxBlock).toMatch(/setSubtitleOption:\s*\(key,\s*value\)\s*=>\s*\{\s*subtitleOptions\.value\[key\]\s*=\s*value\s*\}/)
    expect(source).toMatch(/configCtx:\s*subtitleConfigCtx\.value/)
    if (fileKey === 'subtitleImport') {
      expect(source).toMatch(/namingStrategy:\s*saved\?\.namingStrategy\s*===\s*'subtitle'\s*\?\s*'subtitle'\s*:\s*'audio'/)
    } else {
      expect(source).toMatch(/namingStrategy:\s*'audio'/)
      expect(source).toMatch(/namingStrategy:\s*\['audio',\s*'subtitle'\]\.includes\(namingStrategy\)\s*\?\s*namingStrategy\s*:\s*'audio'/)
    }
  })

  it('SubtitleWorkbenchStage 在 contextMode=pairing 时以 mode=pairing 渲染 SubtitleConfigRail 并传入 configCtx', () => {
    const source = read(files.stage)
    expect(source).toMatch(/v-else-if="ctx\.contextMode === 'pairing'"/)
    expect(source).toMatch(/:ctx="ctx\.configCtx"/)
    expect(source).toMatch(/mode="pairing"/)
  })
})
